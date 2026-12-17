package display

import (
	"context"
	"database/sql"
	"time"

	"trade-push/protocol"
)

const schema = `
CREATE TABLE IF NOT EXISTS trade_reminders (
    id              BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    kafka_topic     VARCHAR(249) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset    BIGINT NOT NULL,
    busi_date       CHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    client_id       VARCHAR(255) NOT NULL,
    entrust_no      VARCHAR(255) NOT NULL,
    body            MEDIUMTEXT NOT NULL,
    stored_at       DATETIME(6) NOT NULL,
    UNIQUE KEY kafka_position (kafka_topic, kafka_partition, kafka_offset),
    KEY lookup_order (busi_date, entrust_no, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin`

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) Init(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, schema)
	return err
}

// Save 返回是否插入了新提醒。同一个 Kafka 位置回放时保留已写入的行。
func (s *Store) Save(ctx context.Context, source protocol.Position, reminder protocol.ReminderEvent) (bool, error) {
	result, err := s.db.ExecContext(ctx, `
INSERT INTO trade_reminders
    (kafka_topic, kafka_partition, kafka_offset, busi_date, client_id, entrust_no, body, stored_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE id = id`,
		source.Topic, source.Partition, source.Offset,
		reminder.BusiDate, reminder.ClientID, reminder.EntrustNo, reminder.Body, time.Now().UTC())
	if err != nil {
		return false, err
	}
	rows, err := result.RowsAffected()
	return rows > 0, err
}

type Reminder struct {
	ID int64 `json:"id"`
	protocol.ReminderEvent
	StoredAt time.Time `json:"stored_at"`
}

type query struct {
	busiDate  string
	entrustNo string
	beforeID  int64
	limit     int
}

func (s *Store) list(ctx context.Context, filter query) ([]Reminder, error) {
	statement := `SELECT id, busi_date, client_id, entrust_no, body, stored_at FROM trade_reminders WHERE 1 = 1`
	var args []any
	if filter.busiDate != "" {
		statement += ` AND busi_date = ?`
		args = append(args, filter.busiDate)
	}
	if filter.entrustNo != "" {
		statement += ` AND entrust_no = ?`
		args = append(args, filter.entrustNo)
	}
	if filter.beforeID > 0 {
		statement += ` AND id < ?`
		args = append(args, filter.beforeID)
	}
	statement += ` ORDER BY id DESC LIMIT ?`
	args = append(args, filter.limit+1)
	rows, err := s.db.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	reminders := make([]Reminder, 0, filter.limit+1)
	for rows.Next() {
		var reminder Reminder
		if err := rows.Scan(&reminder.ID, &reminder.BusiDate, &reminder.ClientID,
			&reminder.EntrustNo, &reminder.Body, &reminder.StoredAt); err != nil {
			return nil, err
		}
		reminders = append(reminders, reminder)
	}
	return reminders, rows.Err()
}
