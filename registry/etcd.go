package registry

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	operationTimeout = 3 * time.Second
	leaseSeconds     = 15
)

type Registry struct {
	client *clientv3.Client
	prefix string
}

func Connect(endpoints []string, namespace string) (*Registry, error) {
	if matched, _ := regexp.MatchString(`^[a-zA-Z0-9_.-]+$`, namespace); !matched {
		return nil, fmt.Errorf("无效的方案 B 命名空间 %q", namespace)
	}
	for _, endpoint := range endpoints {
		if endpoint == "" {
			return nil, fmt.Errorf("需要配置 etcd 地址")
		}
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: operationTimeout})
	if err != nil {
		return nil, err
	}
	return New(client, namespace), nil
}

func New(client *clientv3.Client, namespace string) *Registry {
	return &Registry{client: client, prefix: "/" + namespace + "/"}
}

func (r *Registry) Close() error { return r.client.Close() }

func (r *Registry) members() string           { return r.prefix + "members/" }
func (r *Registry) claim(owner string) string { return r.prefix + "claims/" + owner }

type Membership struct {
	registry *Registry
	id       string
	lease    clientv3.LeaseID
	done     chan struct{}
}

// Register 创建实例租约。认领记录复用该租约，实例离线后才会释放认领权。
func (r *Registry) Register(ctx context.Context, id, address string) (*Membership, error) {
	callCtx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	grant, err := r.client.Grant(callCtx, leaseSeconds)
	if err != nil {
		return nil, fmt.Errorf("申请聚合实例租约: %w", err)
	}
	m := &Membership{registry: r, id: id, lease: grant.ID, done: make(chan struct{})}
	keepAlive, err := r.client.KeepAlive(ctx, m.lease)
	if err != nil {
		m.Close()
		return nil, fmt.Errorf("续约聚合实例: %w", err)
	}
	go func() {
		defer close(m.done)
		for range keepAlive {
		}
	}()
	_, err = r.client.Put(callCtx, r.members()+id, address, clientv3.WithLease(m.lease))
	if err != nil {
		m.Close()
		return nil, fmt.Errorf("注册聚合实例: %w", err)
	}
	return m, nil
}

func (m *Membership) Done() <-chan struct{} { return m.done }

// Drain 先摘除路由，保留租约和成员键直到本实例停止处理存量。
func (m *Membership) Drain(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	key := m.registry.members() + m.id
	result, err := m.registry.client.Txn(ctx).
		If(clientv3.Compare(clientv3.LeaseValue(key), "=", m.lease)).
		Then(clientv3.OpPut(key, "", clientv3.WithLease(m.lease))).Commit()
	if err == nil && !result.Succeeded {
		return fmt.Errorf("实例 %s 的注册租约已失效", m.id)
	}
	return err
}

func (m *Membership) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if _, err := m.registry.client.Revoke(ctx, m.lease); err != nil {
		log.Printf("释放聚合实例租约 id=%s 错误=%v", m.id, err)
	}
}

func (m *Membership) Claim(ctx context.Context, owner string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	r := m.registry
	key := r.claim(owner)
	result, err := r.client.Txn(ctx).
		If(clientv3.Compare(clientv3.Version(r.members()+owner), "=", 0),
			clientv3.Compare(clientv3.Version(key), "=", 0),
			clientv3.Compare(clientv3.LeaseValue(r.members()+m.id), "=", m.lease)).
		Then(clientv3.OpPut(key, m.id, clientv3.WithLease(m.lease))).
		Else(clientv3.OpGet(key)).Commit()
	if err != nil || result.Succeeded {
		return err == nil, err
	}
	// 上次认领超时也可能已生效。当前租约持有的记录可以继续恢复。
	kvs := result.Responses[0].GetResponseRange().Kvs
	return len(kvs) == 1 && kvs[0].Lease == int64(m.lease), nil
}

func (m *Membership) Release(ctx context.Context, owner string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	key := m.registry.claim(owner)
	_, err := m.registry.client.Txn(ctx).
		If(clientv3.Compare(clientv3.LeaseValue(key), "=", m.lease)).
		Then(clientv3.OpDelete(key)).Commit()
	return err
}

// Watch 每次变化后重新读取成员，从快照的下一修订版本续订。
// 前缀同时包含接管键，删除接管键也会触发恢复巡检。
func (r *Registry) Watch(ctx context.Context, update func(map[string]string)) {
	for ctx.Err() == nil {
		callCtx, cancel := context.WithTimeout(ctx, operationTimeout)
		response, err := r.client.Get(callCtx, r.members(), clientv3.WithPrefix())
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("读取聚合实例列表失败: %v", err)
			}
		} else {
			members := make(map[string]string, len(response.Kvs))
			for _, kv := range response.Kvs {
				members[strings.TrimPrefix(string(kv.Key), r.members())] = string(kv.Value)
			}
			update(members)
			watchCtx, stop := context.WithCancel(clientv3.WithRequireLeader(ctx))
			stream := r.client.Watch(watchCtx, r.prefix, clientv3.WithPrefix(), clientv3.WithRev(response.Header.Revision+1))
			event, ok := <-stream
			stop()
			if ok && len(event.Events) > 0 {
				continue
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
}
