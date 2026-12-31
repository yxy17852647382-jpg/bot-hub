package feishu

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const (
	memeCubSearchURL = "https://memecub.com/api/v1/search"
	klipyAPIBase     = "https://api.klipy.com/api/v1"
	ruseoSogouURL    = "https://api.ruseo.cn/api/sogou_bqb"
	apihzBQBURL      = "https://cn.apihz.cn/api/img/apihzbqb.php"
	memeUserAgent    = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

// 搜索词可能发往外部图源，过滤链接、联系方式和已脱敏的内容。
var privateMemeTerm = regexp.MustCompile(`[\p{Cc}@＠/\\]|(?:\p{Nd}[ -]*){7,}|\[REDACTED_SECRET\]`)

// SearchMemes 按词检索一次，按原顺序回填路径。同主题多张依次取不同的图片。
func SearchMemes(ctx context.Context, cfg *config.Config, memeDir, dir string, terms []string) []string {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	positions := make(map[string][]int)
	var queries []string
	for i, term := range terms {
		term = strings.TrimSpace(term)
		if term == "" || len([]rune(term)) > 20 || privateMemeTerm.MatchString(term) || cfg.RedactPrivateValues(term) != term {
			continue
		}
		if len(positions[term]) == 0 {
			queries = append(queries, term)
		}
		positions[term] = append(positions[term], i)
	}
	batch := memeBatch{dir: dir, paths: make([]string, len(terms)), seen: make(map[[32]byte]bool), remaining: 32 << 20}
	for _, term := range queries {
		if ctx.Err() != nil || batch.remaining <= 0 {
			break
		}
		batch.slots = positions[term]
		batch.search(ctx, cfg, memeDir, term)
	}
	return slices.DeleteFunc(batch.paths, func(path string) bool { return path == "" })
}

type memeBatch struct {
	dir       string
	paths     []string
	slots     []int
	seen      map[[32]byte]bool
	remaining int
}

func (b *memeBatch) add(ctx context.Context, reader io.Reader) {
	const maxBytes = 4 << 20
	data, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil || len(data) > maxBytes || len(data) > b.remaining || ctx.Err() != nil {
		return
	}
	ext := map[string]string{"image/png": ".png", "image/gif": ".gif", "image/jpeg": ".jpg", "image/webp": ".webp"}[http.DetectContentType(data)]
	if ext == "" {
		return
	}
	if ext != ".webp" {
		info, _, err := image.DecodeConfig(bytes.NewReader(data))
		if err != nil || info.Width <= 0 || info.Height <= 0 || info.Width > 4096 || info.Height > 4096 {
			return
		}
	}
	hash := sha256.Sum256(data)
	if b.seen[hash] {
		return
	}
	file := filepath.Join(b.dir, fmt.Sprintf("%d%s", b.slots[0], ext))
	if err := os.WriteFile(file, data, 0600); err != nil {
		return
	}
	b.seen[hash] = true
	b.remaining -= len(data)
	b.paths[b.slots[0]] = file
	b.slots = b.slots[1:]
}

func (b *memeBatch) search(ctx context.Context, cfg *config.Config, memeDir, query string) {
	limit := len(b.slots)
	done := func() bool {
		return ctx.Err() != nil || b.remaining <= 0 || len(b.slots) == 0
	}
	if st, e := os.Lstat(memeDir); e == nil && st.IsDir() {
		entries, _ := os.ReadDir(memeDir)
		for _, entry := range entries {
			name := entry.Name()
			if done() {
				break
			}
			if strings.HasPrefix(name, ".") || !entry.Type().IsRegular() || !strings.Contains(name, query) {
				continue
			}
			ext := filepath.Ext(name)
			switch strings.ToLower(ext) {
			case ".png", ".gif", ".jpg", ".jpeg", ".webp":
			default:
				continue
			}
			f, err := os.OpenFile(filepath.Join(memeDir, name), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
			if err != nil {
				continue
			}
			if st, err := f.Stat(); err == nil && st.Mode().IsRegular() && st.Sys().(*syscall.Stat_t).Nlink == 1 {
				b.add(ctx, f)
			}
			f.Close()
		}
	}
	m := cfg.MemesSnapshot()
	if len(b.slots) < limit || done() || m.OnlineProvider == "local" {
		return
	}
	pageSize := max(5, limit)
	client := buildMemeHTTPClient(cfg, 4*time.Second)
	defer client.CloseIdleConnections()
	var hits []string
	switch m.OnlineProvider {
	case "klipy":
		if m.KlipyAPIKey != "" {
			hits = searchKlipy(ctx, client, query, m.KlipyAPIKey, pageSize)
		}
	case "ruseo":
		if m.RuseoAPIKey != "" {
			hits = searchRuseo(ctx, client, query, m.RuseoAPIKey, pageSize)
		}
	case "apihz":
		if m.ApiHZID != "" && m.ApiHZKey != "" {
			hits = searchApiHZ(ctx, client, query, m.ApiHZID, m.ApiHZKey, pageSize)
		}
	case "memecub":
		hits = searchMemeCub(ctx, client, query, m.MemeCubToken, pageSize)
	}
	// 图源返回的任意地址仍需校验并直连公网。代理只接收固定的图源域名，两个客户端均禁用重定向。
	download := &http.Client{Transport: &http.Transport{DialContext: dialMeme}, CheckRedirect: client.CheckRedirect}
	defer download.CloseIdleConnections()
	for _, rawURL := range hits {
		if done() {
			break
		}
		u, err := url.Parse(rawURL)
		if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" || u.Port() != "" && u.Port() != "443" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			continue
		}
		fetch := download
		if m.OnlineProvider == "memecub" && strings.EqualFold(u.Host, "gpic.code-nav.cn") {
			if proxy, err := client.Transport.(*http.Transport).Proxy(req); err == nil && proxy != nil {
				fetch = client
			}
		}
		resp, err := fetch.Do(req)
		if err != nil {
			continue
		}
		if resp.StatusCode == http.StatusOK {
			b.add(ctx, resp.Body)
		}
		resp.Body.Close()
	}
}

func dialMeme(ctx context.Context, network, addr string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	for _, ip := range ips {
		if !ip.IP.IsGlobalUnicast() || ip.IP.IsPrivate() || ip.IP.IsLoopback() || ip.Zone != "" {
			continue
		}
		if v := ip.IP.To4(); v != nil && (v[0] == 100 && v[1] >= 64 && v[1] <= 127 || v[0] == 198 && (v[1] == 18 || v[1] == 19)) {
			continue
		}
		if c, err := (&net.Dialer{}).DialContext(ctx, network, net.JoinHostPort(ip.IP.String(), port)); err == nil {
			return c, nil
		}
	}
	return nil, fmt.Errorf("图片源地址不可用")
}

func buildMemeHTTPClient(cfg *config.Config, timeout time.Duration) *http.Client {
	tr := &http.Transport{}
	px := ""
	if cfg != nil {
		pxSnap := cfg.ProxySnapshot()
		px = strings.TrimSpace(pxSnap.HTTPSProxy)
		if px == "" {
			px = strings.TrimSpace(pxSnap.HTTPProxy)
		}
	}
	if px == "" {
		for _, k := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				px = v
				break
			}
		}
	}
	if px == "" {
		for _, port := range []int{7901, 7890, 7897, 1087} {
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			if c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond); err == nil {
				_ = c.Close()
				px = "http://" + addr
				break
			}
		}
	}
	if px != "" {
		if u, err := url.Parse(px); err == nil {
			tr.Proxy = http.ProxyURL(u)
		}
	} else {
		tr.Proxy = http.ProxyFromEnvironment
	}
	return &http.Client{Timeout: timeout, Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func searchMemeCub(ctx context.Context, client *http.Client, query, token string, limit int) []string {
	u := memeCubSearchURL + "?q=" + url.QueryEscape(query) + "&limit=" + strconv.Itoa(limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", "bot-hub/1.0")
	req.Header.Set("Accept", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var payload struct {
		Data []struct {
			URL string `json:"url"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&payload) != nil {
		return nil
	}
	var urls []string
	for _, it := range payload.Data {
		urls = append(urls, it.URL)
	}
	return urls
}

func searchKlipy(ctx context.Context, client *http.Client, query, apiKey string, limit int) []string {
	var out []string
	for _, kind := range []string{"stickers", "gifs"} {
		params := url.Values{
			"q":           {query},
			"page":        {"1"},
			"per_page":    {strconv.Itoa(limit)},
			"customer_id": {"bot_hub"},
			"locale":      {"zh_CN"},
		}
		u := fmt.Sprintf("%s/%s/%s/search?%s", klipyAPIBase, url.PathEscape(apiKey), kind, params.Encode())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			continue
		}
		req.Header.Set("User-Agent", memeUserAgent)
		req.Header.Set("Accept", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		var raw map[string]any
		_ = json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&raw)
		_ = resp.Body.Close()
		out = append(out, extractKlipyURLs(raw)...)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func extractKlipyURLs(raw map[string]any) []string {
	var items []any
	if d, ok := raw["data"].(map[string]any); ok {
		if arr, ok := d["data"].([]any); ok {
			items = arr
		}
	} else if arr, ok := raw["data"].([]any); ok {
		items = arr
	}
	var out []string
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		fileObj, ok := m["file"].(map[string]any)
		if !ok {
			continue
		}
		found := ""
		for _, sz := range []string{"sm", "md", "hd", "xs"} {
			fm, ok := fileObj[sz].(map[string]any)
			if !ok {
				continue
			}
			for _, f := range []string{"gif", "webp", "png", "jpg"} {
				if entry, ok := fm[f].(map[string]any); ok {
					if u, _ := entry["url"].(string); strings.HasPrefix(u, "http") {
						found = u
						break
					}
				}
			}
			if found != "" {
				break
			}
		}
		if found != "" {
			out = append(out, found)
		}
	}
	return out
}

func searchRuseo(ctx context.Context, client *http.Client, query, apiKey string, limit int) []string {
	params := url.Values{"key": {apiKey}, "words": {query}, "page": {"1"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, ruseoSogouURL+"?"+params.Encode(), nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", memeUserAgent)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-API-Key", apiKey)
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var raw any
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&raw) != nil {
		return nil
	}
	return extractAnyImageURLs(raw, limit)
}

func searchApiHZ(ctx context.Context, client *http.Client, query, userID, apiKey string, limit int) []string {
	q := query
	if len([]rune(q)) > 10 {
		q = string([]rune(q)[:10])
	}
	params := url.Values{
		"id":    {userID},
		"key":   {apiKey},
		"type":  {"2"},
		"words": {q},
		"page":  {"1"},
		"limit": {strconv.Itoa(limit)},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apihzBQBURL+"?"+params.Encode(), nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", memeUserAgent)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var raw any
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&raw) != nil {
		return nil
	}
	return extractAnyImageURLs(raw, limit)
}

func extractAnyImageURLs(v any, limit int) []string {
	var out []string
	seen := map[string]struct{}{}
	var walk func(any)
	walk = func(node any) {
		if len(out) >= limit {
			return
		}
		switch x := node.(type) {
		case string:
			s := strings.TrimSpace(x)
			if (strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "https://")) && len(s) < 1024 {
				if _, ok := seen[s]; !ok {
					seen[s] = struct{}{}
					out = append(out, s)
				}
			}
		case []any:
			for _, it := range x {
				walk(it)
			}
		case map[string]any:
			for _, k := range []string{"url", "img", "image", "src", "res", "data", "list", "items"} {
				if sub, ok := x[k]; ok {
					walk(sub)
				}
			}
		}
	}
	walk(v)
	return out
}
