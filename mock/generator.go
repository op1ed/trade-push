package mock

import (
	cryptorand "crypto/rand"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"

	"trade-push/protocol"
)

type Source string

const (
	NoKey      Source = "no-key"
	ClientKey  Source = "client-key"
	EntrustKey Source = "entrust-key"
	Mixed      Source = "mixed"
)

func ParseSource(value string) (Source, error) {
	source := Source(value)
	switch source {
	case NoKey, ClientKey, EntrustKey, Mixed:
		return source, nil
	default:
		return "", fmt.Errorf("未知来源 %q，可用 no-key、client-key、entrust-key 或 mixed", value)
	}
}

var businessZone = time.FixedZone("UTC+8", 8*60*60)

type order struct {
	// 模板保留同一委托的客户、证券、方向和交易日。
	deal      protocol.DealMsgEvent
	source    Source
	baseCents int64
}

type generator struct {
	runID      string
	orderCount int64
	dealCount  int64
}

func newGenerator() generator {
	return generator{runID: cryptorand.Text()[:12]}
}

func (g *generator) openOrder(now time.Time, source Source) order {
	if source == Mixed {
		choices := [...]Source{NoKey, ClientKey, EntrustKey}
		source = choices[rand.IntN(len(choices))]
	}
	company := rand.IntN(len(companies))
	client := rand.IntN(200) + 1
	g.orderCount++
	return order{
		source:    source,
		baseCents: 500 + int64(company)*185,
		deal: protocol.DealMsgEvent{
			ClientID:   fmt.Sprintf("88%06d", client),
			ClientName: fmt.Sprintf("演示客户%03d", client),
			StockCode:  fmt.Sprintf("%06d", 990001+company),
			StockName:  companies[company],
			Direction:  [2]string{"1", "2"}[rand.IntN(2)],
			BusiDate:   now.In(businessZone).Format("20060102"),
			EntrustNo:  fmt.Sprintf("M%d-%s", g.orderCount, g.runID),
		},
	}
}

func (g *generator) message(current order, now time.Time, shares, priceCents int64) (kafka.Message, error) {
	g.dealCount++
	deal := current.deal
	amount := decimal.NewFromInt(shares)
	price := decimal.New(priceCents, -2)
	deal.Amount = amount.StringFixed(2)
	deal.Price = price.StringFixed(8)
	deal.Balance = amount.Mul(price).StringFixed(2)
	deal.BusiTime = now.In(businessZone).Format("150405")
	deal.BusiID = fmt.Sprintf("%s-%d", g.runID, g.dealCount)
	value, err := deal.Encode()
	if err != nil {
		return kafka.Message{}, err
	}
	message := kafka.Message{Value: value, Time: now}
	switch current.source {
	case ClientKey:
		message.Key = []byte(deal.ClientID)
	case EntrustKey:
		message.Key = []byte(deal.EntrustNo)
	}
	return message, nil
}
