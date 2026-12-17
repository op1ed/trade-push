package pending

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"trade-push/protocol"
)

const operationTimeout = 3 * time.Second

// Store 用每个聚合实例的 Hash 保存已经接收、尚未确认发布的成交。
type Store struct {
	client *redis.Client
	prefix string
}

func New(client *redis.Client, namespace string) *Store {
	return &Store{client: client, prefix: namespace + ":pending:"}
}

// Save 返回本次新写入的记录。已存在的位置同样可以回执，由原接收者继续处理。
func (s *Store) Save(ctx context.Context, owner string, deliveries []protocol.Delivery) ([]protocol.Record, error) {
	values := make([][]byte, len(deliveries))
	for i, delivery := range deliveries {
		value, err := json.Marshal(delivery)
		if err != nil {
			return nil, err
		}
		values[i] = value
	}

	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	key := s.prefix + owner
	commands := make([]*redis.BoolCmd, 0, len(deliveries))
	_, err := s.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for i, delivery := range deliveries {
			commands = append(commands, pipe.HSetNX(ctx, key, field(delivery.Position), values[i]))
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("保存接收备份: %w", err)
	}
	records := make([]protocol.Record, 0, len(deliveries))
	for i, cmd := range commands {
		if cmd.Val() {
			records = append(records, deliveries[i].Record(owner))
		}
	}
	return records, nil
}

// Delete 只清理 Kafka 已确认的提醒所包含的原始记录。
func (s *Store) Delete(ctx context.Context, backups []protocol.Backup) error {
	fields := make(map[string][]string)
	for _, backup := range backups {
		fields[backup.Owner] = append(fields[backup.Owner], field(backup.Position))
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	_, err := s.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		for owner, positions := range fields {
			pipe.HDel(ctx, s.prefix+owner, positions...)
		}
		return nil
	})
	return err
}

func (s *Store) Owners(ctx context.Context) ([]string, error) {
	var owners []string
	var cursor uint64
	for {
		callCtx, cancel := context.WithTimeout(ctx, operationTimeout)
		keys, next, err := s.client.Scan(callCtx, cursor, s.prefix+"*", 100).Result()
		cancel()
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			owners = append(owners, strings.TrimPrefix(key, s.prefix))
		}
		if next == 0 {
			return owners, nil
		}
		cursor = next
	}
}

func (s *Store) Read(ctx context.Context, owner string, cursor uint64) ([]protocol.Record, uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	values, next, err := s.client.HScan(ctx, s.prefix+owner, cursor, "", 100).Result()
	if err != nil {
		return nil, cursor, err
	}
	records := make([]protocol.Record, 0, len(values)/2)
	for i := 0; i < len(values); i += 2 {
		var delivery protocol.Delivery
		if err := json.Unmarshal([]byte(values[i+1]), &delivery); err != nil {
			return nil, cursor, fmt.Errorf("读备份 %s/%s: %w", owner, values[i], err)
		}
		if field(delivery.Position) != values[i] {
			return nil, cursor, fmt.Errorf("备份 %s/%s 的来源不匹配", owner, values[i])
		}
		records = append(records, delivery.Record(owner))
	}
	return records, next, nil
}

func (s *Store) Count(ctx context.Context, owner string) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return s.client.HLen(ctx, s.prefix+owner).Result()
}

func field(source protocol.Position) string {
	return source.Topic + ":" + strconv.Itoa(source.Partition) + ":" + strconv.FormatInt(source.Offset, 10)
}
