package feishu

import (
	"bytes"
	"context"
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

// MemeEntry represents a resolved local or downloaded online meme image ready to upload to Feishu.
type MemeEntry struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	Source string `json:"source"` // "local" | "memecub" | "klipy" | "ruseo" | "apihz"
}

type onlineMemeHit struct {
	URL    string
	Title  string
	Source string
}

// SearchMemes 只检索本地指定图库和已配置图源。候选在本轮私有目录中保存为只读快照。
func SearchMemes(ctx context.Context, cfg *config.Config, memeDir, dir, query string) []MemeEntry {
	if query == "" || cfg == nil {
		return nil
	}
	var items []MemeEntry
	add := func(name, source string, reader io.Reader) {
		const maxBytes = 4 << 20
		data, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
		if err != nil || len(data) > maxBytes || ctx.Err() != nil {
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
		file := filepath.Join(dir, fmt.Sprintf("candidate-%d%s", len(items), ext))
		if err := os.WriteFile(file, data, 0600); err != nil {
			return
		}
		title := strings.Join(strings.Fields(name), " ")
		if title == "" || strings.ContainsAny(title, ":/\\@") || len([]rune(title)) > 48 {
			title = query
		}
		items = append(items, MemeEntry{Name: title, Source: source, Path: file})
	}
	if st, e := os.Lstat(memeDir); e == nil && st.IsDir() {
		entries, _ := os.ReadDir(memeDir)
		for _, entry := range entries {
			name := entry.Name()
			if ctx.Err() != nil || len(items) >= 4 {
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
				add(strings.TrimSuffix(name, ext), "local", f)
			}
			f.Close()
		}
	}
	m := cfg.MemesSnapshot()
	if len(items) > 0 || ctx.Err() != nil || m.OnlineProvider == "local" {
		return items
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	client := buildMemeHTTPClient(cfg, 4*time.Second)
	defer client.CloseIdleConnections()
	var hits []onlineMemeHit
	switch m.OnlineProvider {
	case "klipy":
		if m.KlipyAPIKey != "" {
			hits = searchKlipy(ctx, client, query, m.KlipyAPIKey)
		}
	case "ruseo":
		if m.RuseoAPIKey != "" {
			hits = searchRuseo(ctx, client, query, m.RuseoAPIKey)
		}
	case "apihz":
		if m.ApiHZID != "" && m.ApiHZKey != "" {
			hits = searchApiHZ(ctx, client, query, m.ApiHZID, m.ApiHZKey)
		}
	case "memecub":
		hits = searchMemeCub(ctx, client, query, m.MemeCubToken)
	}
	// 图源返回的任意地址仍需校验并直连公网。代理只接收固定的图源域名，两个客户端均禁用重定向。
	download := &http.Client{Transport: &http.Transport{DialContext: dialMeme}, CheckRedirect: client.CheckRedirect}
	defer download.CloseIdleConnections()
	for _, hit := range hits {
		if ctx.Err() != nil || len(items) == 4 {
			break
		}
		u, err := url.Parse(hit.URL)
		if err != nil || u.Scheme != "https" || u.User != nil || u.Hostname() == "" || u.Port() != "" && u.Port() != "443" {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			continue
		}
		fetch := download
		if hit.Source == "memecub" && strings.EqualFold(u.Host, "gpic.code-nav.cn") {
			if proxy, err := client.Transport.(*http.Transport).Proxy(req); err == nil && proxy != nil {
				fetch = client
			}
		}
		resp, err := fetch.Do(req)
		if err != nil {
			continue
		}
		if resp.StatusCode == http.StatusOK {
			add(hit.Title, hit.Source, resp.Body)
		}
		resp.Body.Close()
	}
	return items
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

func searchMemeCub(ctx context.Context, client *http.Client, query, token string) []onlineMemeHit {
	u := memeCubSearchURL + "?q=" + url.QueryEscape(query) + "&limit=5"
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
			URL     string `json:"url"`
			TitleZH string `json:"title_zh"`
			Title   string `json:"title"`
		} `json:"data"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&payload) != nil {
		return nil
	}
	var zhHits, fallbackHits []onlineMemeHit
	for _, it := range payload.Data {
		if strings.HasPrefix(it.URL, "http://") || strings.HasPrefix(it.URL, "https://") {
			titleZH := strings.TrimSpace(it.TitleZH)
			if titleZH != "" {
				zhHits = append(zhHits, onlineMemeHit{URL: it.URL, Title: titleZH, Source: "memecub"})
				continue
			}
			title := strings.TrimSpace(it.Title)
			if title == "" {
				title = query
			}
			fallbackHits = append(fallbackHits, onlineMemeHit{URL: it.URL, Title: title, Source: "memecub"})
		}
	}
	if len(zhHits) > 0 {
		return zhHits
	}
	return fallbackHits
}

func searchKlipy(ctx context.Context, client *http.Client, query, apiKey string) []onlineMemeHit {
	var out []onlineMemeHit
	for _, kind := range []string{"stickers", "gifs"} {
		params := url.Values{
			"q":           {query},
			"page":        {"1"},
			"per_page":    {"5"},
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
		for _, imgURL := range extractKlipyURLs(raw) {
			out = append(out, onlineMemeHit{URL: imgURL, Title: query, Source: "klipy"})
		}
		if len(out) >= 5 {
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

func searchRuseo(ctx context.Context, client *http.Client, query, apiKey string) []onlineMemeHit {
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
	var out []onlineMemeHit
	for _, u := range extractAnyImageURLs(raw, 5) {
		out = append(out, onlineMemeHit{URL: u, Title: query, Source: "ruseo"})
	}
	return out
}

func searchApiHZ(ctx context.Context, client *http.Client, query, userID, apiKey string) []onlineMemeHit {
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
		"limit": {"5"},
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
	var out []onlineMemeHit
	for _, u := range extractAnyImageURLs(raw, 5) {
		out = append(out, onlineMemeHit{URL: u, Title: q, Source: "apihz"})
	}
	return out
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
