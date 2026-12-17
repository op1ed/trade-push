package direct

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"trade-push/pending"
	"trade-push/registry"
)

const recoveryInterval = 5 * time.Second

type recoveryProgress struct {
	cursor uint64
	loaded bool
}

type recovery struct {
	member    *registry.Membership
	store     *pending.Store
	inbox     *inbox
	claims    map[string]*recoveryProgress
	recovered prometheus.Counter
}

func (r *recovery) run(ctx context.Context, membership *registry.Registry) {
	updates := make(chan map[string]string, 1)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		membership.Watch(ctx, func(members map[string]string) {
			select {
			case <-updates:
			default:
			}
			updates <- members
		})
	}()
	defer func() { <-watchDone }()
	ticker := time.NewTicker(recoveryInterval)
	defer ticker.Stop()
	var members map[string]string
	for ctx.Err() == nil {
		// 启动即巡检，随后由注册变化和周期检查共同触发。
		if err := r.sweep(ctx, members); err != nil && ctx.Err() == nil {
			log.Printf("巡检待接管成交失败: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case members = <-updates:
		case <-ticker.C:
		}
	}
}

func (r *recovery) sweep(ctx context.Context, members map[string]string) error {
	for owner, progress := range r.claims {
		if err := r.restore(ctx, owner, progress); err != nil && ctx.Err() == nil {
			log.Printf("继续接管失败 原实例=%s 错误=%v", owner, err)
		}
	}
	owners, err := r.store.Owners(ctx)
	if err != nil {
		return err
	}
	for _, owner := range owners {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, online := members[owner]
		if owner == r.inbox.owner || online || r.claims[owner] != nil {
			continue
		}
		claimed, err := r.member.Claim(ctx, owner)
		if err != nil {
			return fmt.Errorf("认领 %s: %w", owner, err)
		}
		if claimed {
			log.Printf("接管聚合备份 原实例=%s 接管实例=%s", owner, r.inbox.owner)
			progress := new(recoveryProgress)
			r.claims[owner] = progress
			if err := r.restore(ctx, owner, progress); err != nil && ctx.Err() == nil {
				log.Printf("接管读入失败 原实例=%s 错误=%v", owner, err)
			}
		}
	}
	return nil
}

func (r *recovery) restore(ctx context.Context, owner string, progress *recoveryProgress) error {
	for !progress.loaded {
		records, next, err := r.store.Read(ctx, owner, progress.cursor)
		if err != nil {
			return err
		}
		if err := r.inbox.recover(ctx, records); err != nil {
			return err
		}
		r.recovered.Add(float64(len(records)))
		progress.cursor, progress.loaded = next, next == 0
	}
	count, err := r.store.Count(ctx, owner)
	if err != nil || count != 0 {
		return err
	}
	if err := r.member.Release(ctx, owner); err != nil {
		return err
	}
	delete(r.claims, owner)
	log.Printf("聚合备份已处理完成 原实例=%s", owner)
	return nil
}
