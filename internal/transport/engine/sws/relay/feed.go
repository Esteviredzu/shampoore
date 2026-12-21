package relay

import (
	"encoding/json"
	"math"
	"math/rand/v2"
	"time"

	swsengine "github.com/Esteviredzu/shampoore/internal/transport/engine/sws"
)

var tickSymbols = []string{"BTC/USDT", "ETH/USDT", "SOL/USDT", "EUR/USD", "XAU/USD"}

var seedPrices = map[string]float64{
	"BTC/USDT": 94250.5,
	"ETH/USDT": 3215.4,
	"SOL/USDT": 186.75,
	"EUR/USD":  1.0842,
	"XAU/USD":  2385.6,
}

var priceDecimals = map[string]int{
	"BTC/USDT": 2,
	"ETH/USDT": 2,
	"SOL/USDT": 2,
	"EUR/USD":  4,
	"XAU/USD":  2,
}

type wireSource struct {
	Name     string
	Category string
}

var wireSources = []wireSource{
	{"MarketWire", "markets"},
	{"ChainLedger", "crypto"},
	{"MacroDesk", "macro"},
	{"MetalPulse", "commodities"},
	{"FX Daily", "markets"},
	{"BlockBrief", "crypto"},
}

var wireHeadlines = map[string][]string{
	"crypto": {
		"Spot volumes firm up as ETF creation resumes for a third session",
		"Staking yields hold steady while validator participation edges higher",
		"Network settlement throughput sets a fresh monthly high",
		"Stablecoin supply expands as settlement demand broadens",
		"Exchange balances slip to a multi-month low",
		"Derivatives open interest rebuilds after the weekend reset",
	},
	"markets": {
		"Equity futures point higher ahead of the cash open",
		"Dollar index steadies as rate expectations stabilise",
		"Bond yields ease after a softer activity print",
		"Volatility gauge drifts to a six-week low",
		"Small caps outperform as the rotation broadens",
		"Options desks report steady demand for quarter-end cover",
	},
	"macro": {
		"Policy makers split on the pace of further easing",
		"Headline inflation cools in the preliminary estimate",
		"Factory output beats consensus for a second month",
		"Government auction draws solid demand from overseas buyers",
		"Labour data points to a gradual cooling in hiring",
		"Consumer sentiment recovers from a two-year low",
	},
	"commodities": {
		"Gold holds near recent highs as haven demand persists",
		"Brent firms on tighter prompt supply",
		"Copper extends gains on infrastructure spending",
		"Silver outpaces gold as industrial demand tightens",
		"Natural gas swings on updated weather guidance",
		"Aluminium inventories fall to the lowest level this quarter",
	},
}

type tickQuote struct {
	Price     float64 `json:"price"`
	Change24h float64 `json:"change24h"`
}

type tickNews struct {
	Time     string `json:"time"`
	Source   string `json:"source"`
	Title    string `json:"title"`
	Category string `json:"category"`
}

type tickMessage struct {
	Type    string               `json:"type"`
	TS      int64                `json:"ts"`
	Tickers map[string]tickQuote `json:"tickers"`
	News    []tickNews           `json:"news,omitempty"`
}

type Feed struct {
	prices map[string]float64
	opens  map[string]float64
}

type FeedOptions struct{}

func NewFeed(FeedOptions) *Feed {
	return &Feed{}
}

func (f *Feed) Frames(shape swsengine.Shape) [][]byte {
	msg := f.tick(shape)

	count := shape.Decoy.BurstFrames
	if count <= 0 {
		count = 1
	}
	if count > len(tickSymbols) {
		count = len(tickSymbols)
	}

	out := make([][]byte, 0, count)
	for i := 0; i < count; i++ {
		part := msg
		if count > 1 {
			part.Tickers = make(map[string]tickQuote)
			for j := i; j < len(tickSymbols); j += count {
				symbol := tickSymbols[j]
				if quote, ok := msg.Tickers[symbol]; ok {
					part.Tickers[symbol] = quote
				}
			}
			part.News = nil
			if i == 0 {
				part.News = msg.News
			}
		}
		out = append(out, swsengine.PadPayload(marshalTick(part), shape.Padding))
	}
	return out
}

func marshalTick(msg tickMessage) []byte {
	body, err := json.Marshal(msg)
	if err != nil {

		return []byte(`{"type":"tick"}`)
	}
	return body
}

func (f *Feed) tick(shape swsengine.Shape) tickMessage {
	now := time.Now()
	quotes := make(map[string]tickQuote, len(tickSymbols))
	for _, symbol := range tickSymbols {
		price, open := f.advance(symbol)
		change := 0.0
		if open > 0 {
			change = ((price / open) - 1) * 100
		}
		quotes[symbol] = tickQuote{
			Price:     roundTo(price, priceDecimals[symbol]),
			Change24h: roundTo(change, 2),
		}
	}

	msg := tickMessage{
		Type:    "tick",
		TS:      now.Unix(),
		Tickers: quotes,
	}

	if rand.IntN(4) == 0 {
		msg.News = []tickNews{f.headline(now)}
	}
	return msg
}

func (f *Feed) advance(symbol string) (price, open float64) {
	if f.prices == nil {
		f.prices = make(map[string]float64, len(tickSymbols))
		f.opens = make(map[string]float64, len(tickSymbols))
	}
	seed, ok := seedPrices[symbol]
	if !ok || seed <= 0 {
		seed = 1
	}
	current, ok := f.prices[symbol]
	if !ok || current <= 0 {
		current = seed
		f.opens[symbol] = seed
	}
	open = f.opens[symbol]
	if open <= 0 {
		open = seed
		f.opens[symbol] = seed
	}

	vol := 0.0006
	shock := (rand.Float64() - 0.5) * 2 * vol
	pull := ((seed - current) / seed) * 0.0012
	next := current * (1 + shock + pull)
	if math.IsNaN(next) || math.IsInf(next, 0) || next <= 0 {
		next = current
	}
	f.prices[symbol] = next
	return next, open
}

func (f *Feed) headline(now time.Time) tickNews {
	category := categories[rand.IntN(len(categories))]
	sources := make([]wireSource, 0, len(wireSources))
	for _, source := range wireSources {
		if source.Category == category {
			sources = append(sources, source)
		}
	}
	source := wireSources[rand.IntN(len(wireSources))]
	if len(sources) > 0 {
		source = sources[rand.IntN(len(sources))]
	}
	pool := wireHeadlines[category]
	title := ""
	if len(pool) > 0 {
		title = pool[rand.IntN(len(pool))]
	}
	return tickNews{
		Time:     now.UTC().Format("15:04"),
		Source:   source.Name,
		Title:    title,
		Category: category,
	}
}

var categories = []string{"crypto", "markets", "macro", "commodities"}

func roundTo(value float64, decimals int) float64 {
	if decimals <= 0 {
		return math.Round(value)
	}
	scale := math.Pow(10, float64(decimals))
	return math.Round(value*scale) / scale
}
