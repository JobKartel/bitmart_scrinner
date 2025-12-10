// bitmart_fast_bot.go
package main

import (
	"bytes"
	"compress/flate"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	jsoniter "github.com/json-iterator/go"
	"github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
	tb "gopkg.in/telebot.v4"
)

var jsonx = jsoniter.ConfigFastest

// ----------------- Конфиг BitMart / тайминги -----------------

const (
	wsURL             = "wss://ws-manager-compress.bitmart.com/api?protocol=1.1"
	symbolsDetailsURL = "https://api-cloud.bitmart.com/spot/v1/symbols/details"
	serverTimeURL     = "https://api-cloud.bitmart.com/system/time"

	maxConnsPerIP       = 20  // лимит биржи на IP (публичный WS)
	maxTopicsPerConn    = 115 // лимит биржи на коннект
	topicsPerConn       = 100 // целимся ниже лимита
	subscribeArgsPerMsg = 20  // лимит биржи на args в одном запросе
	subscribeRateWindow = 10 * time.Second
	maxMsgsPerWindow    = 100

	processEvery  = 5 * time.Second  // расчёт окна 5s
	textPingEvery = 10 * time.Second // BitMart принимает текстовый "ping"
	pongTimeout   = 60 * time.Second // контроль живости
	idleTimeout   = 30 * time.Second // нет данных слишком долго -> реконнект

	// Обработка трейдов
	maxTradesPerSymbol = 2000
	windowMs           = int64(5 * time.Second / time.Millisecond)
)

// ----------------- Пользовательские настройки -----------------

type UserSettings struct {
	MinVolumeUSD         float64
	PercentChange        float64
	IntervalDuration     time.Duration
	LastProcessedPerPair map[string]time.Time
	Enabled              bool
}

type UsersData struct {
	sync.RWMutex
	settings map[int64]*UserSettings
}

// ----------------- WS соединение -----------------

type WebSocketConnection struct {
	Conn     *websocket.Conn
	Params   []string // темы "spot/trade:BTC_USDT"
	LastPong time.Time
	LastMsg  time.Time
	IsActive bool
	Mutex    sync.Mutex

	// окно для соблюдения 100 msgs / 10s
	sentInWin     int64
	winStartMilli int64
}

// ----------------- Трейды / буфер -----------------

type TradeData struct {
	Price     float64
	Quantity  float64
	TradeTime int64 // server ms
}

type TradesData struct {
	sync.RWMutex
	bySymbol map[string][]TradeData
}

// ----------------- Оркестратор -----------------

type ProcessingEvent struct {
	trades          TradesData
	users           UsersData
	connections     map[*WebSocketConnection]struct{}
	connMutex       sync.RWMutex
	invalidSymbols  map[string]struct{}
	invalidSymMutex sync.RWMutex
}

func NewProcessingEvent() *ProcessingEvent {
	return &ProcessingEvent{
		trades: TradesData{
			bySymbol: make(map[string][]TradeData),
		},
		users: UsersData{
			settings: make(map[int64]*UserSettings),
		},
		connections:    make(map[*WebSocketConnection]struct{}),
		invalidSymbols: make(map[string]struct{}),
	}
}

// ----------------- Время сервера BitMart -----------------

var serverOffsetMs atomic.Int64 // server_time - local Now

func serverNowMs() int64 { return time.Now().UnixMilli() + serverOffsetMs.Load() }

// ------- ДОБАВЬ: универсальный чанк-хелпер --------

func chunkStrings(in []string, size int) [][]string {
	if size <= 0 {
		return nil
	}
	chunks := make([][]string, 0, (len(in)+size-1)/size)
	for i := 0; i < len(in); i += size {
		j := i + size
		if j > len(in) {
			j = len(in)
		}
		cp := make([]string, j-i)
		copy(cp, in[i:j])
		chunks = append(chunks, cp)
	}
	return chunks
}

// ------- ЗАМЕНИ целиком: startWebSocketAndSend --------

func (p *ProcessingEvent) startWebSocketAndSend(sender *tgSender) {
	// Фоновый мониторинг всех коннектов
	go func() {
		tick := time.NewTicker(10 * time.Second)
		defer tick.Stop()
		for range tick.C {
			p.logWsStats()
			p.checkAndReconnect(sender)
		}
	}()

	for {
		logrus.Info("Starting WS connections...")

		// 1) Получаем весь список торгуемых пар (USDT/USDC)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		symbols, err := fetchUSDTUSDCTradingSymbols(ctx)
		cancel()
		if err != nil || len(symbols) == 0 {
			if err == nil {
				err = errors.New("no symbols")
			}
			logrus.WithError(err).Error("fetch symbols failed; retry in 10s")
			time.Sleep(10 * time.Second)
			continue
		}

		// 2) Формируем список тем вида spot/trade:SYMBOL
		topics := make([]string, 0, len(symbols))
		for _, s := range symbols {
			topics = append(topics, "spot/trade:"+strings.ToUpper(s))
		}

		// 3) Режем на чанки: по лимиту тем на одно подключение
		//    (держим запас от потолка, чтобы не упираться в 115/коннект)
		shards := chunkStrings(topics, topicsPerConn) // topicsPerConn = 100

		// 4) Запускаем подписки для КАЖДОГО чанка, но одновременно не больше maxConnsPerIP
		//    Остальные ждут слота (без отрезания «хвоста»).
		maxParallelDials := 6
		if maxParallelDials > maxConnsPerIP {
			maxParallelDials = maxConnsPerIP
		}
		dialSem := make(chan struct{}, maxParallelDials)

		var started int64
		var wg sync.WaitGroup
		startOne := func(batch []string) {
			wg.Add(1)
			dialSem <- struct{}{}
			go func(batch []string) {
				defer wg.Done()
				defer func() { <-dialSem }()

				// ждём слот по общему лимиту коннектов на IP
				for {
					p.connMutex.RLock()
					cur := len(p.connections)
					p.connMutex.RUnlock()
					if cur < maxConnsPerIP {
						break
					}
					time.Sleep(500 * time.Millisecond)
				}

				time.Sleep(time.Duration(400+rand.Intn(1200)) * time.Millisecond)
				p.startWebSocketConnectionWithReconnect(sender, batch)
			}(batch)
		}

		for _, batch := range shards {
			startOne(batch)
			atomic.AddInt64(&started, 1)
		}

		logrus.WithFields(logrus.Fields{
			"pairs":          len(topics),
			"chunks":         len(shards),
			"topicsPerConn":  topicsPerConn,
			"maxConnsPerIP":  maxConnsPerIP,
			"queued_or_live": atomic.LoadInt64(&started),
		}).Info("WS chunk planner: spawned all chunk runners")

		// wg.Wait() не завершится, пока соединения живы (внутри — бесконечный реконнект).
		// Это именно то, что нужно: остаёмся в этой итерации, пока всё живёт.
		wg.Wait()

		// Сюда попадаем, только если все раннеры вышли (что маловероятно).
		logrus.Error("All WS connections closed. Restarting in 10s")
		time.Sleep(10 * time.Second)
	}
}

func syncServerClock(ctx context.Context) {
	log := logrus.WithField("mod", "srvtime")
	cli := &http.Client{Timeout: 5 * time.Second}
	tk := time.NewTicker(30 * time.Second)
	defer tk.Stop()

	update := func() {
		req, _ := http.NewRequestWithContext(ctx, "GET", serverTimeURL, nil)
		resp, err := cli.Do(req)
		if err != nil {
			log.WithError(err).Warn("time req failed")
			return
		}
		defer resp.Body.Close()
		var out struct {
			Code int `json:"code"`
			Data struct {
				ServerTime int64 `json:"server_time"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			log.WithError(err).Warn("time decode failed")
			return
		}
		if out.Code != 1000 || out.Data.ServerTime == 0 {
			log.WithField("code", out.Code).Warn("bad time code")
			return
		}
		delta := out.Data.ServerTime - time.Now().UnixMilli()
		old := serverOffsetMs.Load()
		if old == 0 {
			serverOffsetMs.Store(delta)
		} else {
			serverOffsetMs.Store((9*old + delta) / 10) // EMA 0.1
		}
	}
	update()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
			update()
		}
	}
}

// ----------------- Получение списка символов -----------------

type SymbolInfo struct {
	Symbol      string `json:"symbol"`
	Base        string `json:"base_currency"`
	Quote       string `json:"quote_currency"`
	TradeStatus string `json:"trade_status"`
}

func fetchUSDTUSDCTradingSymbols(ctx context.Context) ([]string, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", symbolsDetailsURL, nil)
	req.Header.Set("User-Agent", "bitmart-fast-bot/1.0")

	httpCli := &http.Client{
		Timeout: 12 * time.Second,
		Transport: &http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			DisableKeepAlives:   false,
			MaxIdleConns:        256,
			MaxConnsPerHost:     256,
			IdleConnTimeout:     30 * time.Second,
			TLSHandshakeTimeout: 10 * time.Second,
			DialContext: (&net.Dialer{
				Timeout:   8 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
		},
	}

	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		resp, err := httpCli.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
			continue
		}
		if resp.StatusCode != 200 {
			lastErr = fmt.Errorf("symbols http %d", resp.StatusCode)
			resp.Body.Close()
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
			continue
		}
		var out struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Data    struct {
				Symbols []SymbolInfo `json:"symbols"`
			} `json:"data"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			resp.Body.Close()
			lastErr = err
			time.Sleep(time.Duration(250*(attempt+1)) * time.Millisecond)
			continue
		}
		resp.Body.Close()
		if out.Code != 1000 {
			return nil, fmt.Errorf("symbols code %d: %s", out.Code, out.Message)
		}
		var syms []string
		for _, s := range out.Data.Symbols {
			if !strings.EqualFold(s.TradeStatus, "trading") {
				continue
			}
			if !strings.EqualFold(s.Quote, "USDT") && !strings.EqualFold(s.Quote, "USDC") {
				continue
			}
			if s.Symbol == "" || !strings.Contains(s.Symbol, "_") {
				continue
			}
			syms = append(syms, strings.ToUpper(s.Symbol))
		}
		sort.Strings(syms)
		return syms, nil
	}
	return nil, lastErr
}

// ----------------- Подписка батчами (без чтения сокета) -----------------

func (p *ProcessingEvent) subscribeBatchesNoRead(wsConn *WebSocketConnection, timeoutBetweenBatches time.Duration) error {
	conn := wsConn.Conn
	nowMs := time.Now().UnixMilli()
	wsConn.winStartMilli = nowMs
	wsConn.sentInWin = 0

	for i := 0; i < len(wsConn.Params); i += subscribeArgsPerMsg {
		j := i + subscribeArgsPerMsg
		if j > len(wsConn.Params) {
			j = len(wsConn.Params)
		}
		args := wsConn.Params[i:j]
		body := map[string]any{"op": "subscribe", "args": args}

		// соблюдаем окно 100 msgs / 10s
		now := time.Now().UnixMilli()
		if now-wsConn.winStartMilli > subscribeRateWindow.Milliseconds() {
			wsConn.winStartMilli = now
			wsConn.sentInWin = 0
		}
		if wsConn.sentInWin >= maxMsgsPerWindow {
			time.Sleep(subscribeRateWindow)
			wsConn.winStartMilli = time.Now().UnixMilli()
			wsConn.sentInWin = 0
		}

		if err := conn.WriteJSON(body); err != nil {
			return fmt.Errorf("write sub batch: %w", err)
		}
		wsConn.sentInWin++

		// небольшой паузер между батчами, чтобы не «забить» CF
		time.Sleep(timeoutBetweenBatches)
	}
	return nil
}

// ----------------- Чтение сообщений сокета -----------------

func (p *ProcessingEvent) readWebSocketMessages(ctx context.Context, wsConn *WebSocketConnection, done chan<- error) {
	defer func() {
		select {
		case done <- nil:
		default:
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		default:
			mt, payload, err := wsConn.Conn.ReadMessage()
			if err != nil {
				select {
				case done <- err:
				default:
				}
				return
			}

			now := time.Now()
			wsConn.Mutex.Lock()
			wsConn.LastMsg = now
			wsConn.Mutex.Unlock()

			switch mt {
			case websocket.TextMessage:
				// "pong" текстовый
				if isPongText(payload) {
					wsConn.Mutex.Lock()
					wsConn.LastPong = now
					wsConn.Mutex.Unlock()
					continue
				}
				// event-уведомления можно игнорировать

			case websocket.BinaryMessage:
				// BitMart шлёт deflate (raw) в бинаре
				dec, ok := tryInflate(payload)
				if !ok {
					dec = payload
				}
				var base struct {
					Table string          `json:"table"`
					Data  json.RawMessage `json:"data"`
				}
				if jsonx.Unmarshal(dec, &base) != nil {
					continue
				}
				if strings.HasPrefix(base.Table, "spot/trade") && len(base.Data) > 0 {
					p.consumeBitmartTrades(base.Data)
				}
			}
		}
	}
}

func isPongText(b []byte) bool {
	s := strings.TrimSpace(strings.ToLower(string(b)))
	return s == "pong"
}

func tryInflate(payload []byte) ([]byte, bool) {
	r := flate.NewReader(bytes.NewReader(payload))
	defer r.Close()
	out, err := io.ReadAll(r)
	if err != nil {
		return nil, false
	}
	return out, true
}

// низкоуровневый разбор data из BitMart trade
func (p *ProcessingEvent) consumeBitmartTrades(data json.RawMessage) {
	var items []struct {
		Symbol string `json:"symbol"`
		Price  string `json:"price"`
		Size   string `json:"size"`
		MsT    int64  `json:"ms_t"`
		Ts     int64  `json:"ts"`
		ST     int64  `json:"s_t"`
	}
	if err := jsonx.Unmarshal(data, &items); err != nil {
		var wrap struct {
			Data []struct {
				Symbol string `json:"symbol"`
				Price  string `json:"price"`
				Size   string `json:"size"`
				MsT    int64  `json:"ms_t"`
				Ts     int64  `json:"ts"`
				ST     int64  `json:"s_t"`
			} `json:"data"`
		}
		if jsonx.Unmarshal(data, &wrap) == nil && len(wrap.Data) > 0 {
			items = wrap.Data
		} else {
			return
		}
	}

	nowMs := serverNowMs()

	p.trades.Lock()
	defer p.trades.Unlock()

	for _, it := range items {
		if it.Symbol == "" || it.Price == "" || it.Size == "" {
			continue
		}
		price, err1 := strconv.ParseFloat(it.Price, 64)
		qty, err2 := strconv.ParseFloat(it.Size, 64)
		if err1 != nil || err2 != nil || price <= 0 || qty <= 0 {
			continue
		}
		ms := it.MsT
		if ms == 0 {
			ms = it.Ts
		}
		if ms == 0 && it.ST > 0 {
			ms = it.ST * 1000
		}
		if ms == 0 {
			ms = nowMs
		}

		sym := strings.ToUpper(it.Symbol)
		cur := p.trades.bySymbol[sym]

		// удаляем ведущие старые за пределами ~10s
		cutFrom := int64(2 * windowMs)
		threshold := serverNowMs() - cutFrom
		if n := len(cur); n > 0 {
			k := 0
			for k < n && cur[k].TradeTime < threshold {
				k++
			}
			if k > 0 {
				cur = cur[k:]
			}
		}
		if len(cur) >= maxTradesPerSymbol {
			cur = cur[1:]
		}
		cur = append(cur, TradeData{Price: price, Quantity: qty, TradeTime: ms})
		p.trades.bySymbol[sym] = cur
	}
}

// ----------------- Подсчёт метрик и оповещения -----------------

type PairMetrics struct {
	Symbol             string
	PriceChangePercent float64
	TotalVolume        float64
	OpenPrice          float64
	ClosePrice         float64
	High               float64
	Low                float64
}

var pctMode = strings.ToLower(os.Getenv("PCT_MODE")) // close|range|highlow (по умолчанию highlow)

func computeChangePct(c PairMetrics) float64 {
	if c.OpenPrice <= 0 {
		return 0
	}
	switch pctMode {
	case "close":
		return (c.ClosePrice - c.OpenPrice) / c.OpenPrice * 100
	case "range":
		return (c.High - c.Low) / c.OpenPrice * 100
	default:
		up := (c.High - c.OpenPrice) / c.OpenPrice * 100
		down := (c.OpenPrice - c.Low) / c.OpenPrice * 100
		if up >= down {
			return up
		}
		return -down
	}
}

func (p *ProcessingEvent) processTradeDataFor(params []string, sender *tgSender) {
	p.trades.RLock()
	toProcess := make(map[string][]TradeData, len(params))
	for _, ch := range params {
		if sym := symbolFromTopic(ch); sym != "" {
			if ts := p.trades.bySymbol[sym]; len(ts) > 0 {
				cp := make([]TradeData, len(ts))
				copy(cp, ts)
				toProcess[sym] = cp
			}
		}
	}
	p.trades.RUnlock()

	if len(toProcess) == 0 {
		return
	}

	now := serverNowMs()
	from := now - windowMs

	var wg sync.WaitGroup
	wg.Add(len(toProcess))
	for sym, trades := range toProcess {
		go func(symbol string, trades []TradeData) {
			defer wg.Done()

			buf := trades[:0]
			for _, t := range trades {
				if t.TradeTime >= from && t.TradeTime <= now {
					buf = append(buf, t)
				}
			}
			if len(buf) == 0 {
				return
			}
			sort.Slice(buf, func(i, j int) bool { return buf[i].TradeTime < buf[j].TradeTime })

			open := buf[0].Price
			closep := buf[len(buf)-1].Price
			hi, lo := open, open
			vol := 0.0
			for _, t := range buf {
				if t.Price > hi {
					hi = t.Price
				}
				if t.Price < lo {
					lo = t.Price
				}
				vol += t.Price * t.Quantity
			}
			metrics := PairMetrics{
				Symbol:      symbol,
				OpenPrice:   open,
				ClosePrice:  closep,
				High:        hi,
				Low:         lo,
				TotalVolume: vol,
			}
			metrics.PriceChangePercent = computeChangePct(metrics)

			p.notifyUsers(metrics, sender)
		}(sym, trades)
	}
	wg.Wait()
}

func (p *ProcessingEvent) notifyUsers(m PairMetrics, sender *tgSender) {
	p.users.RLock()
	defer p.users.RUnlock()

	now := time.Now()
	for chatID, st := range p.users.settings {
		if st == nil || !st.Enabled {
			continue
		}
		last := st.LastProcessedPerPair[m.Symbol]
		if now.Sub(last) < st.IntervalDuration {
			continue
		}
		if m.TotalVolume >= st.MinVolumeUSD && math.Abs(m.PriceChangePercent) >= st.PercentChange {
			st.LastProcessedPerPair[m.Symbol] = now
			msg := fmt.Sprintf("%s\n%.2f%% %s\nОбъём: %.2f$ %s\n",
				formatPair(m.Symbol),
				m.PriceChangePercent, priceEmoji(m.PriceChangePercent),
				m.TotalVolume, volumeEmoji(m.TotalVolume),
			)
			sender.enqueue(chatID, msg)
		}
	}
}

// ----------------- Telegram: безопасная отправка -----------------

type sendReq struct {
	chatID int64
	text   string
}

type tgSender struct {
	ctx     context.Context
	b       *tb.Bot
	q       chan sendReq
	global  *rate.Limiter
	perChat sync.Map
	log     *logrus.Entry
}

func newTGSender(ctx context.Context, b *tb.Bot) *tgSender {
	return &tgSender{
		ctx:    ctx,
		b:      b,
		q:      make(chan sendReq, 200_000),
		global: rate.NewLimiter(rate.Limit(28), 30),
		log:    logrus.WithField("mod", "tg"),
	}
}

func (s *tgSender) perLimiter(chatID int64) *rate.Limiter {
	if v, ok := s.perChat.Load(chatID); ok {
		return v.(*rate.Limiter)
	}
	var lim *rate.Limiter
	if chatID < 0 {
		lim = rate.NewLimiter(rate.Every(time.Minute/20), 1)
	} else {
		lim = rate.NewLimiter(rate.Every(time.Second), 1)
	}
	s.perChat.Store(chatID, lim)
	return lim
}

var (
	reRetryAfter1   = regexp.MustCompile(`retry[_\s]?after["\s:]*(\d+)`)
	reRetryAfter2   = regexp.MustCompile(`Too Many Requests.*?(\d+)\s*second`)
	alertsEnqueued  atomic.Int64
	alertsSent      atomic.Int64
	alertSendErrors atomic.Int64
)

func parseRetryAfter(err error) time.Duration {
	if err == nil {
		return 0
	}
	s := strings.ToLower(err.Error())
	if m := reRetryAfter1.FindStringSubmatch(s); len(m) == 2 {
		if v, _ := strconv.Atoi(m[1]); v > 0 {
			return time.Duration(v) * time.Second
		}
	}
	if m := reRetryAfter2.FindStringSubmatch(s); len(m) == 2 {
		if v, _ := strconv.Atoi(m[1]); v > 0 {
			return time.Duration(v) * time.Second
		}
	}
	return 0
}

func (s *tgSender) run(workers int) {
	if workers < 1 {
		workers = 1
	}
	for i := 0; i < workers; i++ {
		go s.worker(i)
	}
	go func() {
		t := time.NewTicker(15 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-t.C:
				s.log.WithFields(logrus.Fields{
					"enq":   alertsEnqueued.Load(),
					"sent":  alertsSent.Load(),
					"errs":  alertSendErrors.Load(),
					"queue": len(s.q),
				}).Info("alerts stats")
			}
		}
	}()
}

func (s *tgSender) worker(id int) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case req := <-s.q:
			if err := s.global.Wait(s.ctx); err != nil {
				return
			}
			if err := s.perLimiter(req.chatID).Wait(s.ctx); err != nil {
				return
			}

			var tries int
			for {
				_, err := s.b.Send(&tb.Chat{ID: req.chatID}, req.text)
				if err == nil {
					alertsSent.Add(1)
					break
				}
				tries++
				if ra := parseRetryAfter(err); ra > 0 {
					time.Sleep(ra)
					continue
				}
				if tries < 3 {
					time.Sleep(time.Duration(200*tries) * time.Millisecond)
					continue
				}
				alertSendErrors.Add(1)
				s.log.WithError(err).WithField("chat", req.chatID).Error("send failed")
				break
			}
		}
	}
}

func (s *tgSender) enqueue(chatID int64, text string) {
	select {
	case s.q <- sendReq{chatID: chatID, text: text}:
		alertsEnqueued.Add(1)
	default:
		timer := time.NewTimer(500 * time.Millisecond)
		defer timer.Stop()
		select {
		case s.q <- sendReq{chatID: chatID, text: text}:
			alertsEnqueued.Add(1)
		case <-timer.C:
			alertSendErrors.Add(1)
			s.log.WithField("chat", chatID).Warn("send queue overloaded: drop")
		}
	}
}

// ----------------- Утилиты форматирования -----------------

func formatPair(sym string) string { return strings.ReplaceAll(sym, "_", "/") }

func priceEmoji(p float64) string {
	abs := math.Abs(p)
	switch {
	case abs >= 30:
		if p < 0 {
			return "🔴 🔴 🔴 🔴 🔴"
		}
		return "🟢 🟢 🟢 🟢 🟢"
	case abs >= 20:
		if p < 0 {
			return "🔴 🔴 🔴"
		}
		return "🟢 🟢 🟢"
	case abs >= 10:
		if p < 0 {
			return "🔴 🔴"
		}
		return "🟢 🟢"
	case abs >= 2:
		if p < 0 {
			return "🔴"
		}
		return "🟢"
	default:
		return ""
	}
}

func volumeEmoji(v float64) string {
	switch {
	case v >= 50_000:
		return "🔥 🔥 🔥 🔥 🔥"
	case v >= 40_000:
		return "🔥 🔥 🔥"
	case v >= 30_000:
		return "🔥 🔥"
	case v >= 20_000:
		return "🔥"
	case v >= 10_000:
		return "👁"
	default:
		return ""
	}
}

func symbolFromTopic(t string) string {
	if !strings.HasPrefix(strings.ToLower(t), "spot/trade:") {
		return ""
	}
	parts := strings.SplitN(t, ":", 2)
	if len(parts) != 2 {
		return ""
	}
	return strings.ToUpper(parts[1])
}

func fnv32(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// ----------------- Подключение / реконнект / мониторинг -----------------

func (p *ProcessingEvent) logWsStats() {
	p.connMutex.RLock()
	conns := make([]*WebSocketConnection, 0, len(p.connections))
	for c := range p.connections {
		conns = append(conns, c)
	}
	p.connMutex.RUnlock()

	uniq := make(map[string]struct{}, 4096)
	for _, c := range conns {
		for _, ch := range c.Params {
			if s := symbolFromTopic(ch); s != "" {
				uniq[s] = struct{}{}
			}
		}
	}
	logrus.WithFields(logrus.Fields{
		"pairs":       len(uniq),
		"connections": len(conns),
	}).Info("WS stats")
}

func (p *ProcessingEvent) checkAndReconnect(sender *tgSender) {
	p.connMutex.RLock()
	conns := make([]*WebSocketConnection, 0, len(p.connections))
	for c := range p.connections {
		conns = append(conns, c)
	}
	p.connMutex.RUnlock()

	for _, wsConn := range conns {
		wsConn.Mutex.Lock()
		inactive := !wsConn.IsActive ||
			time.Since(wsConn.LastPong) > pongTimeout ||
			time.Since(wsConn.LastMsg) > idleTimeout
		params := append([]string(nil), wsConn.Params...)
		wsConn.Mutex.Unlock()

		if inactive {
			logrus.Warnf("Connection inactive, reconnecting... topics=%d", len(params))
			if wsConn.Conn != nil {
				_ = wsConn.Conn.Close()
			}
			p.connMutex.Lock()
			delete(p.connections, wsConn)
			p.connMutex.Unlock()
			go p.startWebSocketConnectionWithReconnect(sender, params)
		}
	}
}

func (p *ProcessingEvent) startWebSocketConnectionWithReconnect(sender *tgSender, params []string) {
	baseDelay := 2 * time.Second
	maxDelay := 5 * time.Minute
	delay := baseDelay

	for {
		if err := p.startWebSocketConnection(sender, params); err == nil {
			delay = baseDelay
			continue
		} else {
			logrus.WithError(err).Warnf("WS failed; retry in %s", delay)
		}
		time.Sleep(delay)
		next := time.Duration(float64(delay) * 1.6)
		if next > maxDelay {
			next = maxDelay
		}
		delay = next
	}
}

func (p *ProcessingEvent) startWebSocketConnection(sender *tgSender, params []string) error {
	dialer := *websocket.DefaultDialer
	dialer.Proxy = http.ProxyFromEnvironment
	dialer.HandshakeTimeout = 12 * time.Second
	dialer.EnableCompression = false // сервер и так шлёт binary deflate

	h := http.Header{
		"Origin":     []string{"https://www.bitmart.com"},
		"User-Agent": []string{"bitmart-fast-bot/1.0"},
	}
	conn, resp, err := dialer.Dial(wsURL, h)
	if err != nil {
		if resp != nil {
			_ = resp.Body.Close()
		}
		return fmt.Errorf("dial: %w", err)
	}
	logrus.WithField("topics", len(params)).Info("WS connected")

	conn.SetReadLimit(32 << 20)

	wsConn := &WebSocketConnection{
		Conn:          conn,
		Params:        append([]string(nil), params...),
		LastPong:      time.Now(),
		LastMsg:       time.Now(),
		IsActive:      true,
		winStartMilli: time.Now().UnixMilli(),
	}

	// pong/ping
	conn.SetPongHandler(func(appData string) error {
		wsConn.Mutex.Lock()
		wsConn.LastPong = time.Now()
		wsConn.Mutex.Unlock()
		return nil
	})
	conn.SetPingHandler(func(appData string) error {
		_ = conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
		wsConn.Mutex.Lock()
		wsConn.LastPong = time.Now()
		wsConn.Mutex.Unlock()
		return nil
	})

	// подписка батчами без чтения
	if err := p.subscribeBatchesNoRead(wsConn, 50*time.Millisecond); err != nil {
		_ = conn.Close()
		return err
	}

	// регистрируем коннект
	p.connMutex.Lock()
	p.connections[wsConn] = struct{}{}
	p.connMutex.Unlock()

	// тикеры
	dataTicker := time.NewTicker(processEvery)
	textPingTicker := time.NewTicker(textPingEvery)
	done := make(chan error, 1)

	defer func() {
		dataTicker.Stop()
		textPingTicker.Stop()
		p.connMutex.Lock()
		wsConn.IsActive = false
		delete(p.connections, wsConn)
		p.connMutex.Unlock()
		_ = conn.Close()
	}()

	// Reader
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.readWebSocketMessages(ctx, wsConn, done)

	for {
		select {
		case <-dataTicker.C:
			p.processTradeDataFor(wsConn.Params, sender)

		case <-textPingTicker.C:
			_ = conn.WriteMessage(websocket.TextMessage, []byte("ping"))

		case err := <-done:
			if err == nil {
				return fmt.Errorf("reader closed")
			}
			return fmt.Errorf("reader error: %w", err)
		}
	}
}

// ----------------- Telegram команды -----------------

func ensureUser(ud *UsersData, chatID int64) *UserSettings {
	ud.Lock()
	defer ud.Unlock()
	if st, ok := ud.settings[chatID]; ok {
		return st
	}
	st := &UserSettings{
		MinVolumeUSD:         2000,
		PercentChange:        2.0,
		IntervalDuration:     5 * time.Second,
		LastProcessedPerPair: make(map[string]time.Time),
		Enabled:              true,
	}
	ud.settings[chatID] = st
	return st
}

func setupTelegram(bot *tb.Bot, proc *ProcessingEvent, sender *tgSender) {
	bot.Handle("/start", func(c tb.Context) error {
		st := ensureUser(&proc.users, c.Chat().ID)
		return c.Send(fmt.Sprintf(
			"Привет! Я BitMart 5s screener.\n"+
				"Параметры по умолчанию:\n• Объём: %.2f $\n• Δ%%: %.2f%%\n• Интервал: %s\n"+
				"Команды:\n/set <объём$> <процент> <интервал>\n/on /off /status",
			st.MinVolumeUSD, st.PercentChange, st.IntervalDuration,
		))
	})

	bot.Handle("/status", func(c tb.Context) error {
		st := ensureUser(&proc.users, c.Chat().ID)
		mode := pctMode
		if mode == "" {
			mode = "highlow"
		}
		return c.Send(fmt.Sprintf(
			"Объём: %.2f $, Δ%%: %.2f%%, Интервал: %s, mode=%s, enabled=%v",
			st.MinVolumeUSD, st.PercentChange, st.IntervalDuration, mode, st.Enabled,
		))
	})

	bot.Handle("/on", func(c tb.Context) error {
		st := ensureUser(&proc.users, c.Chat().ID)
		st.Enabled = true
		return c.Send("Алерты включены ✅")
	})

	bot.Handle("/off", func(c tb.Context) error {
		st := ensureUser(&proc.users, c.Chat().ID)
		st.Enabled = false
		return c.Send("Алерты выключены ⛔️")
	})

	bot.Handle("/set", func(c tb.Context) error {
		args := c.Args()
		if len(args) != 3 {
			return c.Send("❌ Нужно 3 параметра: /set [объём$] [процент] [интервал]\nПример: /set 3000 2 5s")
		}
		vol, err1 := strconv.ParseFloat(args[0], 64)
		pct, err2 := strconv.ParseFloat(args[1], 64)
		dur, err3 := time.ParseDuration(args[2])
		if err1 != nil || vol <= 0 {
			return c.Send("❌ Неверный объём. Пример: 3000")
		}
		if err2 != nil || pct <= 0 {
			return c.Send("❌ Неверный процент. Пример: 2")
		}
		if err3 != nil || dur < time.Second {
			return c.Send("❌ Неверный интервал. Пример: 5s")
		}
		st := ensureUser(&proc.users, c.Chat().ID)
		st.MinVolumeUSD = vol
		st.PercentChange = pct
		st.IntervalDuration = dur
		return c.Send(fmt.Sprintf("✅ Установлено:\n• Мин. объём: %.2f $\n• Изм. цены: %.2f%%\n• Интервал: %s",
			vol, pct, dur))
	})
}

// ----------------- main -----------------

func main() {
	logrus.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})
	if strings.ToLower(os.Getenv("LOG_LEVEL")) == "debug" {
		logrus.SetLevel(logrus.DebugLevel)
	}

	token := os.Getenv("TELEGRAM_BOT_TOKEN")
	if token == "" {
		logrus.Fatal("TELEGRAM_BOT_TOKEN is not set")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go syncServerClock(ctx)

	// Telegram
	bot, err := tb.NewBot(tb.Settings{
		Token:  token,
		Poller: &tb.LongPoller{Timeout: 10 * time.Second},
	})
	if err != nil {
		logrus.Fatalf("telegram init: %v", err)
	}

	proc := NewProcessingEvent()
	sender := newTGSender(ctx, bot)
	sender.run(8)
	setupTelegram(bot, proc, sender)

	// ws-процессинг
	go proc.startWebSocketAndSend(sender)

	logrus.Info("BitMart fast bot started")
	bot.Start()
}
