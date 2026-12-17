package direct

import (
	"context"
	"log"
	"sort"
	"strconv"
	"sync"

	"github.com/cespare/xxhash/v2"
	"google.golang.org/grpc"
)

const virtualNodes = 128

type target struct {
	id      string
	address string
	conn    *grpc.ClientConn
}

type ringNode struct {
	hash   uint64
	target *target
}

type hashRing []ringNode

func (ring hashRing) lookup(key []byte) *target {
	if len(ring) == 0 {
		return nil
	}
	hash := xxhash.Sum64(key)
	index := sort.Search(len(ring), func(i int) bool { return ring[i].hash >= hash })
	return ring[index%len(ring)].target
}

// Router 用 etcd 的成员快照维护哈希环及可复用的 gRPC 连接。
type Router struct {
	mu      sync.Mutex
	targets map[string]*target
	ring    hashRing
	changed chan struct{}
}

func NewRouter() *Router {
	return &Router{targets: make(map[string]*target), changed: make(chan struct{})}
}

func (r *Router) Update(members map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, destination := range r.targets {
		if members[id] != destination.address {
			destination.conn.Close()
			delete(r.targets, id)
		}
	}
	for id, address := range members {
		if address == "" || r.targets[id] != nil {
			continue
		}
		conn, err := connect(address)
		if err != nil {
			log.Printf("创建聚合连接失败 id=%s 地址=%s 错误=%v", id, address, err)
			continue
		}
		r.targets[id] = &target{id: id, address: address, conn: conn}
	}
	ring := make(hashRing, 0, len(r.targets)*virtualNodes)
	for _, destination := range r.targets {
		for index := range virtualNodes {
			id := destination.id + ":" + strconv.Itoa(index)
			ring = append(ring, ringNode{hash: xxhash.Sum64String(id), target: destination})
		}
	}
	sort.Slice(ring, func(i, j int) bool {
		if ring[i].hash == ring[j].hash {
			return ring[i].target.id < ring[j].target.id
		}
		return ring[i].hash < ring[j].hash
	})
	r.ring = ring
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *Router) snapshot() (hashRing, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ring, r.changed
}

func (r *Router) waitForTarget(ctx context.Context) (hashRing, error) {
	for ctx.Err() == nil {
		ring, changed := r.snapshot()
		if len(ring) > 0 {
			return ring, nil
		}
		select {
		case <-ctx.Done():
		case <-changed:
		}
	}
	return nil, ctx.Err()
}

func (r *Router) Close() { r.Update(nil) }
