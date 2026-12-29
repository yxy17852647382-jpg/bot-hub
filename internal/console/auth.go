package console

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	sessionCookieName        = "fob_session"
	sessionMaxAgeSeconds     = 400 * 24 * 3600 // 400 days (browser maximum per RFC 6265bis)
	sessionRenewAfterSeconds = 3600            // auto-extend cookie once per hour on active requests

	loginMaxFailures  = 5
	loginLockDuration = 60 * time.Second
	loginIdleReset    = 15 * time.Minute
)

type authMode int

const (
	authNone authMode = iota
	authAdminToken
	authSessionCookie
)

type loginBucket struct {
	failures    int
	lockedUntil time.Time
	lastSeen    time.Time
}

type loginRateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*loginBucket
}

func newLoginRateLimiter() *loginRateLimiter {
	return &loginRateLimiter{
		buckets: make(map[string]*loginBucket),
	}
}

func clientRateKey(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	host = strings.Trim(host, "[]")
	ip := net.ParseIP(host)
	if ip != nil && ip.IsLoopback() {
		if cf := strings.TrimSpace(r.Header.Get("CF-Connecting-IP")); cf != "" {
			return "cf:" + cf
		}
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			first := strings.TrimSpace(strings.Split(xff, ",")[0])
			if first != "" {
				return "xff:" + first
			}
		}
		if xri := strings.TrimSpace(r.Header.Get("X-Real-IP")); xri != "" {
			return "xri:" + xri
		}
	}
	if host == "" {
		return "unknown"
	}
	return "ip:" + host
}

func (l *loginRateLimiter) checkLocked(key string, now time.Time) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b, ok := l.buckets[key]
	if !ok {
		return false, 0
	}
	if now.Before(b.lockedUntil) {
		rem := int(b.lockedUntil.Sub(now).Seconds()) + 1
		if rem < 1 {
			rem = 1
		}
		return true, rem
	}
	if now.Sub(b.lastSeen) > loginIdleReset {
		delete(l.buckets, key)
	}
	return false, 0
}

func (l *loginRateLimiter) recordFailure(key string, now time.Time) (bool, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.buckets) > 512 {
		for k, v := range l.buckets {
			if now.Sub(v.lastSeen) > loginIdleReset && now.After(v.lockedUntil) {
				delete(l.buckets, k)
			}
		}
	}
	b, ok := l.buckets[key]
	if !ok {
		b = &loginBucket{}
		l.buckets[key] = b
	} else if now.After(b.lockedUntil) && (b.failures >= loginMaxFailures || now.Sub(b.lastSeen) > loginIdleReset) {
		b.failures = 0
	}
	b.failures++
	b.lastSeen = now
	if b.failures >= loginMaxFailures {
		b.lockedUntil = now.Add(loginLockDuration)
		return true, int(loginLockDuration.Seconds())
	}
	return false, loginMaxFailures - b.failures
}

func (l *loginRateLimiter) reset(key string) {
	l.mu.Lock()
	delete(l.buckets, key)
	l.mu.Unlock()
}

func isHTTPSRequest(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	if proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); strings.EqualFold(proto, "https") {
		return true
	}
	if cfVisitor := r.Header.Get("Cf-Visitor"); strings.Contains(strings.ToLower(cfVisitor), `"scheme":"https"`) {
		return true
	}
	return false
}

func (s *Server) sessionSigningKey() []byte {
	mac := hmac.New(sha256.New, []byte(s.adminToken))
	_, _ = mac.Write([]byte("bothub-web-session-v1:"))
	_, _ = mac.Write([]byte(s.cfg.CurrentWebKey()))
	return mac.Sum(nil)
}

func (s *Server) buildSessionToken(now time.Time) (string, time.Time) {
	issued := now.Unix()
	expTime := now.Add(time.Duration(sessionMaxAgeSeconds) * time.Second)
	expires := expTime.Unix()
	payload := fmt.Sprintf("v1.%d.%d", issued, expires)
	mac := hmac.New(sha256.New, s.sessionSigningKey())
	_, _ = mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))
	return payload + "." + sig, expTime
}

func (s *Server) verifySessionCookie(r *http.Request) (valid bool, issuedAt int64) {
	c, err := r.Cookie(sessionCookieName)
	if err != nil || c == nil {
		return false, 0
	}
	raw := strings.TrimSpace(c.Value)
	parts := strings.Split(raw, ".")
	if len(parts) != 4 || parts[0] != "v1" {
		return false, 0
	}
	issued, err1 := strconv.ParseInt(parts[1], 10, 64)
	expires, err2 := strconv.ParseInt(parts[2], 10, 64)
	if err1 != nil || err2 != nil {
		return false, 0
	}
	now := time.Now().Unix()
	if now > expires {
		return false, 0
	}
	payload := fmt.Sprintf("v1.%d.%d", issued, expires)
	mac := hmac.New(sha256.New, s.sessionSigningKey())
	_, _ = mac.Write([]byte(payload))
	expectedSig := hex.EncodeToString(mac.Sum(nil))
	if subtle.ConstantTimeCompare([]byte(parts[3]), []byte(expectedSig)) != 1 {
		return false, 0
	}
	return true, issued
}

func (s *Server) issueSessionCookie(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	tok, expTime := s.buildSessionToken(now)
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    tok,
		Path:     "/",
		MaxAge:   sessionMaxAgeSeconds,
		Expires:  expTime,
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
	})
}

func (s *Server) clearSessionCookie(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		Secure:   isHTTPSRequest(r),
		SameSite: http.SameSiteLaxMode,
	})
}

func (s *Server) maybeRenewSessionCookie(w http.ResponseWriter, r *http.Request, issuedAt int64) {
	if issuedAt <= 0 {
		return
	}
	if time.Now().Unix()-issuedAt >= sessionRenewAfterSeconds {
		s.issueSessionCookie(w, r)
	}
}

func (s *Server) authenticateRequest(r *http.Request) (authMode, int64) {
	if h := strings.TrimSpace(r.Header.Get("X-FOB-Admin-Token")); h != "" &&
		subtle.ConstantTimeCompare([]byte(h), []byte(s.adminToken)) == 1 {
		return authAdminToken, 0
	}
	if ok, issued := s.verifySessionCookie(r); ok {
		isSafeMethod := r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions
		if !isSafeMethod {
			csrf := strings.TrimSpace(r.Header.Get("X-FOB-Token"))
			if csrf == "" || subtle.ConstantTimeCompare([]byte(csrf), []byte(s.csrfToken)) != 1 {
				return authNone, 0
			}
		}
		return authSessionCookie, issued
	}
	return authNone, 0
}

func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	rateKey := clientRateKey(r)
	if locked, retrySec := s.loginLimiter.checkLocked(rateKey, now); locked {
		writeJSON(w, http.StatusTooManyRequests, map[string]any{
			"ok":            false,
			"error":         "too_many_attempts",
			"retry_seconds": retrySec,
			"message":       fmt.Sprintf("尝试次数过多，请 %d 秒后再试", retrySec),
		})
		return
	}

	var body struct {
		WebKey string `json:"web_key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid_json"})
		return
	}
	candidate := strings.TrimSpace(body.WebKey)
	curKey := s.cfg.CurrentWebKey()
	if candidate == "" || curKey == "" || subtle.ConstantTimeCompare([]byte(candidate), []byte(curKey)) != 1 {
		locked, info := s.loginLimiter.recordFailure(rateKey, now)
		if locked {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"ok":            false,
				"error":         "too_many_attempts",
				"retry_seconds": info,
				"message":       fmt.Sprintf("密钥连续错误过多，已临时锁定 %d 秒", info),
			})
			return
		}
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"ok":                 false,
			"error":              "invalid_web_key",
			"remaining_attempts": info,
			"message":            fmt.Sprintf("Web Key 不正确（还可尝试 %d 次）", info),
		})
		return
	}

	s.loginLimiter.reset(rateKey)
	s.issueSessionCookie(w, r)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAuthLogout(w http.ResponseWriter, r *http.Request) {
	s.clearSessionCookie(w, r)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) serveLoginPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write([]byte(loginPageHTML))
}

const loginPageHTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light">
<title>登录 · BotHub</title>
<link rel="icon" type="image/svg+xml" href="/favicon.svg?v=6">
<link rel="icon" type="image/png" href="/favicon.png?v=6">
<link rel="apple-touch-icon" href="/favicon.png?v=6">
<style>
  :root {
    --canvas: #f6f6f4;
    --surface: #ffffff;
    --ink: #17181c;
    --ink-2: #4b505c;
    --ink-3: #7d8392;
    --border: #e5e6eb;
    --border-soft: #eef0f3;
    --accent: #181a1f;
    --rose: #dc2626;
    --rose-bg: #fef2f2;
    --font-sans: -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", sans-serif;
    --font-mono: "SF Mono", ui-monospace, Menlo, Consolas, monospace;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    min-height: 100dvh;
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 20px;
    background: radial-gradient(circle at 50% 0%, #ffffff 0%, var(--canvas) 72%);
    font-family: var(--font-sans);
    color: var(--ink);
    -webkit-font-smoothing: antialiased;
  }
  .login-card {
    width: 100%;
    max-width: 408px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 18px;
    padding: 28px 26px 24px;
    box-shadow: 0 12px 32px rgba(15, 23, 42, 0.06), 0 1px 2px rgba(15, 23, 42, 0.04);
  }
  .brand-row {
    display: flex;
    align-items: center;
    gap: 11px;
    margin-bottom: 18px;
  }
  .brand-row img {
    width: 36px;
    height: 36px;
    border-radius: 10px;
    flex-shrink: 0;
  }
  .brand-title {
    font-size: 18px;
    font-weight: 700;
    letter-spacing: -0.02em;
    line-height: 1.2;
  }
  .brand-sub {
    font-size: 12.5px;
    color: var(--ink-3);
    margin-top: 2px;
  }
  .field-label {
    font-size: 12.5px;
    font-weight: 600;
    color: var(--ink-2);
    margin-bottom: 7px;
  }
  .key-input-wrap {
    position: relative;
    display: flex;
    align-items: center;
  }
  .key-input-wrap input {
    width: 100%;
    height: 42px;
    padding: 0 42px 0 13px;
    border: 1px solid var(--border);
    border-radius: 10px;
    font-size: 16px;
    font-family: var(--font-mono);
    color: var(--ink);
    background: #fbfbfc;
    outline: none;
    transition: border-color 150ms ease, background 150ms ease, box-shadow 150ms ease;
  }
  .key-input-wrap input:focus {
    background: #fff;
    border-color: #2c313a;
    box-shadow: 0 0 0 3px rgba(24, 26, 31, 0.08);
  }
  .eye-btn {
    position: absolute;
    right: 6px;
    top: 50%;
    transform: translateY(-50%);
    z-index: 3;
    width: 30px;
    height: 30px;
    padding: 0;
    border: none;
    background: transparent;
    color: var(--ink-3);
    border-radius: 7px;
    cursor: pointer;
    display: inline-flex;
    align-items: center;
    justify-content: center;
  }
  .eye-btn svg { pointer-events: none; }
  .eye-btn:hover { color: var(--ink); background: var(--border-soft); }
  .submit-btn {
    margin-top: 14px;
    width: 100%;
    height: 42px;
    border: none;
    border-radius: 10px;
    background: var(--accent);
    color: #fff;
    font-size: 14px;
    font-weight: 600;
    cursor: pointer;
    transition: opacity 150ms ease, transform 80ms ease;
  }
  .submit-btn:hover { opacity: 0.92; }
  .submit-btn:active { transform: scale(0.992); }
  .submit-btn:disabled { opacity: 0.55; cursor: not-allowed; }
  .err-box {
    display: none;
    margin-top: 12px;
    padding: 9px 12px;
    border-radius: 9px;
    background: var(--rose-bg);
    border: 1px solid #fecaca;
    color: var(--rose);
    font-size: 12.5px;
    line-height: 1.45;
  }
  .help-box {
    margin-top: 18px;
    padding: 12px 13px;
    border-radius: 11px;
    background: #f8f9fb;
    border: 1px solid var(--border-soft);
    font-size: 12px;
    color: var(--ink-2);
    line-height: 1.65;
  }
  .help-box code {
    font-family: var(--font-mono);
    font-size: 11.5px;
    background: #eef0f4;
    padding: 1.5px 5px;
    border-radius: 5px;
    color: var(--ink);
  }
</style>
</head>
<body>
  <form class="login-card" onsubmit="doLogin(event)">
    <div class="brand-row">
      <img src="/favicon.svg?v=6" alt="BotHub">
      <div>
        <div class="brand-title">BotHub 控制台</div>
        <div class="brand-sub">输入 Web Key 解锁管理端（登录态自动续期）</div>
      </div>
    </div>
    <div class="field-label">Web 访问密钥（Web Key）</div>
    <div class="key-input-wrap">
      <input id="web-key-input" type="password" autocomplete="off" spellcheck="false" placeholder="如 bhk_xxxxxxxxxxxxxxxxxxxx" autofocus required>
      <button type="button" id="btn-toggle-eye" class="eye-btn" onmousedown="event.preventDefault()" onclick="toggleEye(this)" title="显示/隐藏密钥" aria-label="显示或隐藏密钥">
        <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"/><circle cx="12" cy="12" r="3"/></svg>
      </button>
    </div>
    <div id="err-box" class="err-box"></div>
    <button id="btn-submit" type="submit" class="submit-btn">进入控制台</button>
    <div class="help-box">
      <div><b>如何获取或找回密钥？</b></div>
      <div>1. 在飞书 / 钉钉私聊已绑定的机器人发送 <code>/web</code></div>
      <div>2. 或在电脑终端运行 <code>bot-hub web</code> 查看、<code>bot-hub web --set-key &lt;新密码&gt;</code> 自定义</div>
    </div>
  </form>
<script>
function toggleEye(btn) {
  const inp = document.getElementById("web-key-input");
  if (!inp) return;
  const show = inp.getAttribute("type") === "password" || inp.type === "password";
  const nextType = show ? "text" : "password";
  inp.type = nextType;
  inp.setAttribute("type", nextType);
  const targetBtn = btn || document.getElementById("btn-toggle-eye");
  if (targetBtn) {
    targetBtn.innerHTML = show
      ? '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19m-6.72-1.07a3 3 0 1 1-4.24-4.24"/><line x1="1" y1="1" x2="23" y2="23"/></svg>'
      : '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z"/><circle cx="12" cy="12" r="3"/></svg>';
  }
}
async function doLogin(e) {
  e.preventDefault();
  const inp = document.getElementById("web-key-input");
  const btn = document.getElementById("btn-submit");
  const err = document.getElementById("err-box");
  const key = (inp.value || "").trim();
  if (!key) return;
  err.style.display = "none";
  btn.disabled = true;
  btn.textContent = "验证中…";
  try {
    const res = await fetch("/api/auth/login", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ web_key: key }),
      cache: "no-store"
    });
    const data = await res.json().catch(() => ({}));
    if (res.ok && data.ok) {
      btn.textContent = "登录成功，正在进入…";
      window.location.reload();
      return;
    }
    err.textContent = data.message || "Web Key 验证失败，请重试";
    err.style.display = "block";
  } catch (ex) {
    err.textContent = "网络请求失败：" + (ex.message || "请检查服务状态");
    err.style.display = "block";
  } finally {
    btn.disabled = false;
    if (btn.textContent === "验证中…") btn.textContent = "进入控制台";
  }
}
</script>
</body>
</html>`
