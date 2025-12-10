// bitmart_5s_screener_bot.go
package main

import (
	"bytes"
	"compress/flate"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/gorilla/websocket"
	jsoniter "github.com/json-iterator/go"
	"github.com/sirupsen/logrus"
	tb "gopkg.in/telebot.v4"
)

var jsonx = jsoniter.ConfigFastest

// ===================== Константы и настройки =====================
const (
	// BitMart WS (Public, Spot)
	wsURL = "wss://ws-manager-compress.bitmart.com/api?protocol=1.1"

	// REST для списка инструментов
	symbolsDetailsURL = "https://api-cloud.bitmart.com/spot/v1/symbols/details"

	// Ограничения BitMart WS Public (safe defaults по доке)
	maxConnsPerIP       = 20 // максимум соединений на IP (держим запас)
	topicsPerConnTarget = 80 // держим ниже ~115, оставляем запас
	subscribeArgsMax    = 20 // максимум топиков в одном сообщении подписки

	// Тайминги
	readTimeout       = 25 * time.Second // мягкий дедлайн чтения
	idleReconnect     = 30 * time.Second // если нет данных слишком долго — реконнект
	textPingInterval  = 10 * time.Second // BitMart ожидает текстовый "ping"
	processEvery      = 2 * time.Second  // шаг обработки свечей
	connOpenStaggerLo = 800 * time.Millisecond
	connOpenStaggerHi = 1200 * time.Millisecond
)

// ↑ ack/subscribe параметры
const (
	handshakeAckWait = 10 * time.Second       // ожидание ack
	subMsgSpacing    = 200 * time.Millisecond // пауза между batched subscribe
)

// ===================== Модели и глобальные структуры =====================

type TradeData struct {
	Price     float64
	Quantity  float64
	TradeTime int64 // ms
}

type TradesStore struct {
	sync.RWMutex
	bySymbol map[string][]TradeData // symbol -> trades buffer
}

type UserSettings struct {
	MinVolumeUSD       float64
	PriceChangePercent float64
	Interval           time.Duration
	Enabled            bool
	LastSentPerSymbol  map[string]time.Time
}

type Users struct {
	sync.RWMutex
	data map[int64]*UserSettings // chatID -> settings
}

type WebSocketConnection struct {
	Conn      *websocket.Conn
	Params    []string     // список каналов ("spot/trade:SYMBOL")
	LastMsg   atomic.Int64 // unix ms последнего входящего сообщения (включая pong)
	LastPong  atomic.Int64 // unix ms последнего pong
	TradeMsgs atomic.Int64 // сколько trade-элементов обработано (для health-логов)
	Active    atomic.Bool
	mu        sync.Mutex
}

type Processing struct {
	trades  TradesStore
	users   Users
	connsMu sync.RWMutex
	conns   map[*WebSocketConnection]struct{}

	invalidSymMu sync.RWMutex
	invalidSym   map[string]struct{} // символы, которые не удалось подписать
}

// ===================== Инициализация логгера =====================
func init() {
	logrus.SetFormatter(&logrus.TextFormatter{FullTimestamp: true})
	lvl := strings.ToLower(os.Getenv("LOG_LEVEL"))
	if lvl == "debug" {
		logrus.SetLevel(logrus.DebugLevel)
	} else {
		logrus.SetLevel(logrus.InfoLevel)
	}
	rand.Seed(time.Now().UnixNano())
}

// ===================== Утилиты =====================

func formatPair(sym string) string {
	if strings.Contains(sym, "_") {
		return strings.ReplaceAll(sym, "_", "/")
	}
	return sym
}

func priceDots(v float64) string {
	return fmt.Sprintf("%.2f", v)
}

func getPriceEmoji(p float64) string {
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

func getVolumeEmoji(v float64) string {
	switch {
	case v >= 50000:
		return "🔥 🔥 🔥 🔥 🔥"
	case v >= 40000:
		return "🔥 🔥 🔥"
	case v >= 30000:
		return "🔥 🔥"
	case v >= 20000:
		return "🔥"
	case v >= 10000:
		return "👁"
	default:
		return ""
	}
}

// ASCII-фильтр символов (убираем «греческие/китайские» и пр.)
func isASCIIUnderscoreAlnum(s string) bool {
	for _, r := range s {
		if r == '_' {
			continue
		}
		if r > unicode.MaxASCII || !(unicode.IsUpper(r) || unicode.IsDigit(r)) {
			return false
		}
	}
	return true
}

func filterSymbolsASCII(syms []string) []string {
	out := make([]string, 0, len(syms))
	for _, s := range syms {
		if isASCIIUnderscoreAlnum(s) {
			out = append(out, s)
		}
	}
	return out
}

// ===================== REST: список символов (USDT/USDC, trading) =====================

type bmSymbol struct {
	Symbol      string `json:"symbol"`
	Base        string `json:"base_currency"`
	Quote       string `json:"quote_currency"`
	TradeStatus string `json:"trade_status"`
}

type bmSymbolsResp struct {
	Code int `json:"code"`
	Data struct {
		Symbols []bmSymbol `json:"symbols"`
	} `json:"data"`
}

func fetchUSDTUSDCTradingSymbols(ctx context.Context) ([]string, error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, symbolsDetailsURL, nil)
	req.Header.Set("User-Agent", "bitmart-5s-screener-bot/1.0")
	httpCli := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		DisableKeepAlives:   false,
		MaxIdleConns:        200,
		MaxConnsPerHost:     200,
		IdleConnTimeout:     30 * time.Second,
		TLSHandshakeTimeout: 10 * time.Second,
		DialContext:         (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
	}}

	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		resp, err := httpCli.Do(req)
		if err != nil {
			lastErr = err
			time.Sleep(time.Duration(300*(attempt+1)) * time.Millisecond)
			continue
		}
		if resp.StatusCode != 200 {
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("symbols http %d", resp.StatusCode)
			time.Sleep(time.Duration(300*(attempt+1)) * time.Millisecond)
			continue
		}
		var out bmSymbolsResp
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			_ = resp.Body.Close()
			lastErr = err
			time.Sleep(time.Duration(300*(attempt+1)) * time.Millisecond)
			continue
		}
		_ = resp.Body.Close()
		if out.Code != 1000 {
			return nil, fmt.Errorf("symbols code %d", out.Code)
		}
		var syms []string
		for _, s := range out.Data.Symbols {
			if strings.EqualFold(s.TradeStatus, "trading") &&
				(strings.EqualFold(s.Quote, "USDT") || strings.EqualFold(s.Quote, "USDC")) {
				syms = append(syms, strings.ToUpper(s.Symbol))
			}
		}
		sort.Strings(syms)
		return syms, nil
	}
	return nil, lastErr
}

// ===================== BitMart WS: подписка и чтение =====================

type eventMsg struct {
	Event        string `json:"event"`
	Topic        string `json:"topic"`
	ErrorCode    string `json:"errorCode"`
	ErrorMessage string `json:"errorMessage"`
}

type tableMsg struct {
	Table string          `json:"table"`
	Data  json.RawMessage `json:"data"`
}

type tradePayload struct {
	Data []struct {
		Symbol string `json:"symbol"`
		Price  string `json:"price"`
		Size   string `json:"size"`
		MsT    int64  `json:"ms_t"`
		Ts     int64  `json:"ts"`
		ST     int64  `json:"s_t"`
		Side   string `json:"side"`
	} `json:"data"`
}

func inflateMaybe(payload []byte) ([]byte, error) {
	// zlib (RFC1950): сразу видно по заголовку, вернёт ошибку если не zlib
	if zr, err := zlib.NewReader(bytes.NewReader(payload)); err == nil {
		defer zr.Close()
		return io.ReadAll(zr)
	}

	// raw DEFLATE (RFC1951): у flate.NewReader нет ошибки при создании
	fr := flate.NewReader(bytes.NewReader(payload))
	defer fr.Close()
	return io.ReadAll(fr)
}

// Подписка батчами с ACK
func subscribeBatchesWithAck(conn *websocket.Conn, channels []string) ([]string, error) {
	ok := make([]string, 0, len(channels))

	// keep-alive во время рукопожатия (текстовый ping/pong)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		t := time.NewTicker(8 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = conn.WriteMessage(websocket.TextMessage, []byte("ping"))
			}
		}
	}()

	for i := 0; i < len(channels); i += subscribeArgsMax {
		j := i + subscribeArgsMax
		if j > len(channels) {
			j = len(channels)
		}
		batch := channels[i:j]

		req := map[string]any{"op": "subscribe", "args": batch}
		if err := conn.WriteJSON(req); err != nil {
			return ok, fmt.Errorf("write subscribe: %w", err)
		}
		time.Sleep(subMsgSpacing) // бережём лимит ~100/10с

		need := make(map[string]struct{}, len(batch))
		for _, t := range batch {
			need[t] = struct{}{}
		}

		deadline := time.Now().Add(handshakeAckWait)
		for len(need) > 0 && time.Now().Before(deadline) {
			_ = conn.SetReadDeadline(time.Now().Add(4 * time.Second))

			mt, payload, err := conn.ReadMessage()
			if err != nil {
				return ok, fmt.Errorf("read during ack: %w", err)
			}

			switch mt {
			case websocket.BinaryMessage:
				// мог прийти маркет-датабинарь до ACK — распакуем и игнорируем
				if _, derr := inflateMaybe(payload); derr != nil {
					logrus.WithError(derr).Debug("inflate during-ack failed (ignored)")
				}
				continue
			case websocket.TextMessage:
				s := strings.TrimSpace(string(payload))
				if s == "ping" {
					_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
					_ = conn.WriteMessage(websocket.TextMessage, []byte("pong"))
					continue
				}
				if s == "pong" {
					continue
				}

				var ev eventMsg
				if jsonx.Unmarshal(payload, &ev) == nil && ev.Event != "" {
					if strings.EqualFold(ev.Event, "subscribe") && ev.Topic != "" {
						if _, ok2 := need[ev.Topic]; ok2 {
							ok = append(ok, ev.Topic)
							delete(need, ev.Topic)
						}
						continue
					}
					if ev.ErrorCode != "" && ev.Topic != "" {
						logrus.WithFields(logrus.Fields{
							"topic": ev.Topic, "code": ev.ErrorCode, "msg": ev.ErrorMessage,
						}).Warn("subscribe error")
						delete(need, ev.Topic)
						continue
					}
				}
			default:
				continue
			}
		}

		if len(need) > 0 {
			missing := make([]string, 0, len(need))
			for t := range need {
				missing = append(missing, t)
			}
			sort.Strings(missing)
			logrus.WithField("missing", strings.Join(missing, ",")).Warn("Not all topics acknowledged in batch")
		}
	}

	if len(ok) == 0 {
		return ok, errors.New("no topics acknowledged")
	}
	return ok, nil
}

func (p *Processing) readLoop(ctx context.Context, ws *WebSocketConnection) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			mt, payload, err := ws.Conn.ReadMessage()
			if err != nil {
				return err
			}

			now := time.Now().UnixMilli()
			ws.LastMsg.Store(now)
			_ = ws.Conn.SetReadDeadline(time.Now().Add(readTimeout))

			// Декомпрессия бинаря: не рвём коннект при ошибке
			if mt == websocket.BinaryMessage {
				dec, derr := inflateMaybe(payload)
				if derr != nil {
					logrus.WithError(derr).Debug("inflate failed; skipping frame")
					continue
				}
				payload = dec
			} else if mt != websocket.TextMessage {
				continue
			}

			txt := strings.TrimSpace(string(payload))
			if txt == "pong" {
				ws.LastPong.Store(now)
				continue
			}

			if txt == "ping" {
				ws.LastPong.Store(now)
				_ = ws.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = ws.Conn.WriteMessage(websocket.TextMessage, []byte("pong"))
				continue
			}

			// event (ack / error)
			var ev eventMsg
			if jsonx.Unmarshal(payload, &ev) == nil && ev.Event != "" {
				continue
			}

			// market data
			var base tableMsg
			if err := jsonx.Unmarshal(payload, &base); err != nil {
				logrus.WithError(err).Debug("json parse (base)")
				continue
			}
			if strings.HasPrefix(base.Table, "spot/trade") {
				var pl tradePayload
				if err := jsonx.Unmarshal(payload, &pl); err != nil {
					if base.Data != nil {
						_ = jsonx.Unmarshal(base.Data, &pl.Data)
					}
				}
				if len(pl.Data) == 0 {
					continue
				}

				ws.TradeMsgs.Add(int64(len(pl.Data)))

				p.trades.Lock()
				for _, d := range pl.Data {
					if d.Symbol == "" {
						continue
					}
					pr, e1 := strconv.ParseFloat(d.Price, 64)
					sz, e2 := strconv.ParseFloat(d.Size, 64)
					if e1 != nil || e2 != nil {
						continue
					}
					ts := d.MsT
					if ts == 0 {
						ts = d.Ts
					}
					if ts == 0 && d.ST > 0 {
						ts = d.ST * 1000
					}
					if ts == 0 {
						ts = now
					}

					buf := p.trades.bySymbol[d.Symbol]
					buf = append(buf, TradeData{Price: pr, Quantity: sz, TradeTime: ts})
					const capMax = 2000
					if len(buf) > capMax {
						buf = buf[len(buf)-capMax:]
					}
					p.trades.bySymbol[d.Symbol] = buf
				}
				p.trades.Unlock()
			}
		}
	}
}

// Пинг-поток для WS: шлём текстовый "ping" и контролируем idle
func (p *Processing) keepAliveLoop(ctx context.Context, ws *WebSocketConnection) error {
	pingTicker := time.NewTicker(textPingInterval)
	defer pingTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-pingTicker.C:
			lastMsg := time.UnixMilli(ws.LastMsg.Load())
			if time.Since(lastMsg) > idleReconnect {
				return errors.New("idle timeout, reconnect")
			}
			_ = ws.Conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := ws.Conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
				return fmt.Errorf("write ping: %w", err)
			}
		}
	}
}

// ===================== Обработка 5-секундных свечей =====================

type PairMetrics struct {
	Symbol             string
	OpenPrice          float64
	ClosePrice         float64
	High               float64
	Low                float64
	TotalVolumeUSD     float64
	PriceChangePercent float64 // signed (Close-Open)/Open*100
}

func (p *Processing) processOnceAndNotify(bot *tb.Bot) {
	nowMs := time.Now().UnixMilli()
	fromMs := nowMs - 5000

	p.trades.RLock()
	if len(p.trades.bySymbol) == 0 {
		p.trades.RUnlock()
		return
	}
	snapshot := make(map[string][]TradeData, len(p.trades.bySymbol))
	for sym, arr := range p.trades.bySymbol {
		snapshot[sym] = append([]TradeData(nil), arr...)
	}
	p.trades.RUnlock()

	var wg sync.WaitGroup
	var inWin, passVol, passPct, passBoth, sent atomic.Int64

	for sym, trades := range snapshot {
		wg.Add(1)
		go func(sym string, trades []TradeData) {
			defer wg.Done()
			filtered := make([]TradeData, 0, len(trades))
			for _, t := range trades {
				if t.TradeTime >= fromMs && t.TradeTime <= nowMs {
					filtered = append(filtered, t)
				}
			}
			if len(filtered) == 0 {
				return
			}
			inWin.Add(1)

			sort.Slice(filtered, func(i, j int) bool { return filtered[i].TradeTime < filtered[j].TradeTime })
			open := filtered[0].Price
			closep := filtered[len(filtered)-1].Price
			hi, lo := open, open
			vol := 0.0
			for _, t := range filtered {
				if t.Price > hi {
					hi = t.Price
				}
				if t.Price < lo {
					lo = t.Price
				}
				vol += t.Price * t.Quantity // quote ~ USD (USDT/USDC)
			}
			if open <= 0 {
				return
			}
			change := (closep - open) / open * 100.0

			metrics := &PairMetrics{
				Symbol:             sym,
				OpenPrice:          open,
				ClosePrice:         closep,
				High:               hi,
				Low:                lo,
				TotalVolumeUSD:     vol,
				PriceChangePercent: change,
			}

			// предфильтры для диагностики (по первому включенному пользователю)
			p.users.RLock()
			for _, st := range p.users.data {
				if st == nil || !st.Enabled {
					continue
				}
				volOK := metrics.TotalVolumeUSD >= st.MinVolumeUSD
				pctOK := math.Abs(metrics.PriceChangePercent) >= st.PriceChangePercent

				if volOK {
					passVol.Add(1)
				}
				if pctOK {
					passPct.Add(1)
				}
				if volOK && pctOK {
					passBoth.Add(1)
				}
				break
			}
			p.users.RUnlock()

			p.notifyUsers(metrics, bot, &sent)
		}(sym, trades)
	}
	wg.Wait()

	logrus.WithFields(logrus.Fields{
		"pairs_with_trades_5s": inWin.Load(),
		"pass_volume":          passVol.Load(),
		"pass_percent":         passPct.Load(),
		"pass_both":            passBoth.Load(),
		"sent_scheduled":       sent.Load(),
	}).Info("5s window stats")

	// подчистим старые трейды из основного хранилища
	p.trades.Lock()
	for sym, trades := range p.trades.bySymbol {
		kept := trades[:0]
		for _, t := range trades {
			if t.TradeTime >= nowMs-10_000 {
				kept = append(kept, t)
			}
		}
		if len(kept) == 0 {
			delete(p.trades.bySymbol, sym)
			continue
		}
		p.trades.bySymbol[sym] = kept
	}
	p.trades.Unlock()
}

func (p *Processing) notifyUsers(m *PairMetrics, bot *tb.Bot, sent *atomic.Int64) {
	p.users.RLock()
	users := make(map[int64]*UserSettings, len(p.users.data))
	for id, st := range p.users.data {
		users[id] = st
	}
	p.users.RUnlock()

	now := time.Now()

	for chatID, st := range users {
		if st == nil || !st.Enabled {
			continue
		}
		if m.TotalVolumeUSD < st.MinVolumeUSD {
			continue
		}
		if math.Abs(m.PriceChangePercent) < st.PriceChangePercent {
			continue
		}
		last := st.LastSentPerSymbol[m.Symbol]
		if !last.IsZero() && now.Sub(last) < st.Interval {
			continue
		}

		// обновим last-срок (под lock)
		p.users.Lock()
		st2 := p.users.data[chatID]
		if st2 != nil {
			if st2.LastSentPerSymbol == nil {
				st2.LastSentPerSymbol = map[string]time.Time{}
			}
			st2.LastSentPerSymbol[m.Symbol] = now
		}
		p.users.Unlock()

		if sent != nil {
			sent.Add(1)
		}

		// отправим сообщение
		go func(chatID int64) {
			text := fmt.Sprintf(
				"`%s`\n%.2f%% %s\nОбъём: %s$ %s\n",
				formatPair(m.Symbol),
				m.PriceChangePercent,
				getPriceEmoji(m.PriceChangePercent),
				priceDots(m.TotalVolumeUSD),
				getVolumeEmoji(m.TotalVolumeUSD),
			)

			for i := 0; i < 3; i++ {
				if _, err := bot.Send(tb.ChatID(chatID), text, &tb.SendOptions{ParseMode: tb.ModeMarkdown}); err == nil {
					return
				}
				time.Sleep(time.Duration(i+1) * time.Second)
			}
			logrus.WithField("chat", chatID).Warn("telegram send failed (3 attempts)")
		}(chatID)
	}
}

// ===================== Управление WS-соединениями =====================

func (p *Processing) startWSForBatch(ctx context.Context, bot *tb.Bot, params []string) {
	dialer := *websocket.DefaultDialer
	dialer.Proxy = http.ProxyFromEnvironment
	dialer.HandshakeTimeout = 12 * time.Second
	// ВАЖНО: не используем permessage-deflate, данные уже сжаты в бинарном payload
	dialer.EnableCompression = false

	conn, _, err := dialer.Dial(wsURL, nil)
	if err != nil {
		logrus.WithError(err).Error("WS dial failed")
		return
	}

	ws := &WebSocketConnection{Conn: conn, Params: params}
	now := time.Now().UnixMilli()
	ws.LastMsg.Store(now)
	ws.LastPong.Store(now)
	ws.Active.Store(true)

	// Подписки с ack (батчи по 20)
	okParams, subErr := subscribeBatchesWithAck(conn, params)
	if subErr != nil || len(okParams) == 0 {
		logrus.WithError(subErr).Error("subscriptions failed")
		_ = conn.Close()
		return
	}
	ws.Params = okParams

	// Зарегистрировать соединение
	p.connsMu.Lock()
	if p.conns == nil {
		p.conns = map[*WebSocketConnection]struct{}{}
	}
	p.conns[ws] = struct{}{}
	p.connsMu.Unlock()

	// Настройки чтения
	_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
	conn.SetCloseHandler(func(code int, text string) error {
		logrus.WithFields(logrus.Fields{"code": code, "text": text}).Warn("WS CloseHandler")
		return nil
	})

	// Лог по ACK’ам
	logrus.WithFields(logrus.Fields{
		"acked":     len(okParams),
		"requested": len(params),
	}).Info("WS subscribed topics")

	// Health-лог раз в 10с
	ctxRun, cancel := context.WithCancel(ctx)
	defer cancel()
	statsCtx, statsCancel := context.WithCancel(ctxRun)
	defer statsCancel()
	go func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		var prev int64
		for {
			select {
			case <-statsCtx.Done():
				return
			case <-t.C:
				now := time.Now()
				lastMsg := ws.LastMsg.Load()
				lastPong := ws.LastPong.Load()
				cur := ws.TradeMsgs.Load()
				delta := cur - prev
				prev = cur
				logrus.WithFields(logrus.Fields{
					"topics":         len(ws.Params),
					"trade_msgs_10s": delta,
					"since_msg_ms":   now.Sub(time.UnixMilli(lastMsg)).Milliseconds(),
					"since_pong_ms":  now.Sub(time.UnixMilli(lastPong)).Milliseconds(),
				}).Info("WS health")
			}
		}
	}()

	// reader + keepalive
	errCh := make(chan error, 2)
	go func() { errCh <- p.readLoop(ctxRun, ws) }()
	go func() { errCh <- p.keepAliveLoop(ctxRun, ws) }()

	for {
		select {
		case <-ctxRun.Done():
			_ = conn.Close()
			return
		case err := <-errCh:
			if err != nil {
				logrus.WithError(err).Warn("WS loop ended; reconnecting later")
			}
			_ = conn.Close()
			p.connsMu.Lock()
			delete(p.conns, ws)
			p.connsMu.Unlock()
			return
		}
	}
}

// Публичная функция запуска всех коннектов по батчам
func (p *Processing) runAllConnections(ctx context.Context, bot *tb.Bot, symbols []string) {
	// Строим каналы для подписки по трейдам
	channels := make([]string, 0, len(symbols))
	for _, s := range symbols {
		channels = append(channels, "spot/trade:"+strings.ToUpper(s))
	}

	// Раскладываем по соединениям ~100 каналов на одно
	var batches [][]string
	for i := 0; i < len(channels); i += topicsPerConnTarget {
		j := i + topicsPerConnTarget
		if j > len(channels) {
			j = len(channels)
		}
		batches = append(batches, channels[i:j])
	}

	if len(batches) > maxConnsPerIP {
		logrus.Warnf("Требуется %d соединений (> %d лимит). Будут запущены только первые %d батчей.", len(batches), maxConnsPerIP, maxConnsPerIP)
		batches = batches[:maxConnsPerIP]
	}

	// Лёгкий «разброс» стартов, чтобы не уткнуться в лимиты
	var wg sync.WaitGroup
	sem := make(chan struct{}, len(batches)) // все параллельно — ок, но с джиттером
	for _, batch := range batches {
		wg.Add(1)
		sem <- struct{}{}
		bcopy := append([]string(nil), batch...)
		go func(params []string) {
			defer wg.Done()
			defer func() { <-sem }()
			time.Sleep(connOpenStaggerLo + time.Duration(rand.Intn(int(connOpenStaggerHi-connOpenStaggerLo))))
			p.startWSForBatch(ctx, bot, params)
		}(bcopy)
	}
	wg.Wait()
}

// ===================== Telegram: команды и настройки пользователей =====================

func parseNumberArg(s string) (float64, error) {
	s = strings.TrimSpace(s)
	s = strings.TrimSuffix(s, "%")
	s = strings.ReplaceAll(s, ",", ".")
	return strconv.ParseFloat(s, 64)
}

func (p *Processing) ensureUser(chatID int64) *UserSettings {
	p.users.Lock()
	defer p.users.Unlock()
	if p.users.data == nil {
		p.users.data = map[int64]*UserSettings{}
	}
	if st, ok := p.users.data[chatID]; ok {
		return st
	}
	st := &UserSettings{
		MinVolumeUSD:       2000,
		PriceChangePercent: 2.0,
		Interval:           5 * time.Second,
		Enabled:            true,
		LastSentPerSymbol:  map[string]time.Time{},
	}
	p.users.data[chatID] = st
	return st
}

func (p *Processing) setupTelegram(bot *tb.Bot) {
	bot.Handle("/start", func(c tb.Context) error {
		st := p.ensureUser(c.Chat().ID)
		txt := fmt.Sprintf(
			"Привет! Я BitMart 5s screener бот.\n"+
				"Подписан на ВСЕ пары с котировкой USDT/USDC и строю 5-сек свечи.\n\n"+
				"Текущие пороги:\n"+
				"• Объём (5s): %.2f USD\n"+
				"• Δ%% (|C-O|/O*100): %.3f%%\n"+
				"• Интервал оповещений: %s\n\n"+
				"Команды:\n"+
				"/set volume percent interval  — задать пороги и интервал (напр. /set 2000 2 5s)\n"+
				"/status — показать текущие настройки\n"+
				"/on /off — включить/выключить оповещения\n",
			st.MinVolumeUSD, st.PriceChangePercent, st.Interval,
		)
		return c.Reply(txt)
	})

	bot.Handle("/status", func(c tb.Context) error {
		st := p.ensureUser(c.Chat().ID)
		return c.Reply(fmt.Sprintf("Объём: %.2f USD, Δ%%: %.3f%%, интервал: %s, enabled=%v",
			st.MinVolumeUSD, st.PriceChangePercent, st.Interval, st.Enabled))
	})

	bot.Handle("/on", func(c tb.Context) error {
		st := p.ensureUser(c.Chat().ID)
		st.Enabled = true
		return c.Reply("Алерты включены ✅")
	})

	bot.Handle("/off", func(c tb.Context) error {
		st := p.ensureUser(c.Chat().ID)
		st.Enabled = false
		return c.Reply("Алерты выключены ⛔️")
	})

	bot.Handle("/set", func(c tb.Context) error {
		args := c.Args()
		if len(args) != 3 {
			return c.Reply("❌ Требуется 3 параметра: /set [объём$] [процент] [интервал]\nНапример: /set 3000 2 5s")
		}
		vol, err1 := parseNumberArg(args[0])
		pct, err2 := parseNumberArg(args[1])
		d, err3 := time.ParseDuration(args[2])
		if err1 != nil || vol <= 0 {
			return c.Reply("❌ Неверный объём. Пример: 3000")
		}
		if err2 != nil || pct <= 0 {
			return c.Reply("❌ Неверный процент. Пример: 2")
		}
		if err3 != nil || d < time.Second {
			return c.Reply("❌ Неверный интервал. Пример: 5s")
		}

		st := p.ensureUser(c.Chat().ID)
		st.MinVolumeUSD = vol
		st.PriceChangePercent = pct
		st.Interval = d

		if pct > 20 {
			_ = c.Reply("⚠️ Вы поставили очень высокий порог по цене. Для большего числа алертов попробуйте 0.5–2%.")
		}

		return c.Reply(fmt.Sprintf("✅ Установлено:\n• Мин. объём: %.2f $\n• Изм. цены: %.2f%%\n• Интервал: %s",
			vol, pct, d))
	})
}

// ===================== MAIN =====================

func main() {
	// Telegram
	token := os.Getenv("TELEGRAM_BOT_TOKEN")
	if token == "" {
		token = "7909241694:AAGTPuEM1wFHj73FOdDRUnmkhEp5zCR8xIA"
	}
	bot, err := tb.NewBot(tb.Settings{Token: token, Poller: &tb.LongPoller{Timeout: 10 * time.Second}})
	if err != nil {
		logrus.Fatalf("telegram init: %v", err)
	}

	proc := &Processing{
		trades:     TradesStore{bySymbol: map[string][]TradeData{}},
		users:      Users{data: map[int64]*UserSettings{}},
		conns:      map[*WebSocketConnection]struct{}{},
		invalidSym: map[string]struct{}{},
	}

	proc.setupTelegram(bot)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 1) Получаем список символов
	logrus.Info("Запрашиваем пары USDT/USDC с BitMart...")
	symbols, err := fetchUSDTUSDCTradingSymbols(ctx)
	if err != nil {
		logrus.Fatalf("fetch symbols: %v", err)
	}
	if len(symbols) == 0 {
		logrus.Fatal("нет доступных символов")
	}

	// ASCII-фильтр символов до подписки (например, убрать Π_USDT)
	total := len(symbols)
	symbols = filterSymbolsASCII(symbols)
	logrus.Infof("Получено %d пар; к подписке после ASCII-фильтра: %d", total, len(symbols))

	// 2) Запускаем WS-коннекты по батчам
	go func() {
		for {
			proc.runAllConnections(ctx, bot, symbols)
			logrus.Warn("Все WS соединения закрылись. Перезапуск через 10с...")
			time.Sleep(10 * time.Second)
		}
	}()

	// 3) Тик обработки свечей (глобально один)
	go func() {
		ticker := time.NewTicker(processEvery)
		defer ticker.Stop()
		for range ticker.C {
			proc.processOnceAndNotify(bot)
		}
	}()

	logrus.Info("Запуск Telegram бота...")
	bot.Start()
}
