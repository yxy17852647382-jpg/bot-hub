package service

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/agent-bridge/bot-hub/internal/config"
)

const DefaultUpdateRepo = "yxy17852647382-jpg/bot-hub"

type UpdateInfo struct {
	CurrentVersion string `json:"current_version"`
	LatestVersion  string `json:"latest_version"`
	HasUpdate      bool   `json:"has_update"`
	ReleaseNotes   string `json:"release_notes,omitempty"`
	AssetName      string `json:"asset_name,omitempty"`
	DownloadURL    string `json:"download_url,omitempty"`
	ExecutablePath string `json:"executable_path"`
	ConfigPath     string `json:"config_path"`
	OS             string `json:"os"`
	Arch           string `json:"arch"`
	CanAutoApply   bool   `json:"can_auto_apply"`
	Message        string `json:"message,omitempty"`
}

func detectUpdateRepo(cfg *config.Config) string {
	if cfg != nil && strings.TrimSpace(cfg.Service.UpdateRepo) != "" {
		return cleanRepoSlug(cfg.Service.UpdateRepo)
	}
	return DefaultUpdateRepo
}

func cleanRepoSlug(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "https://github.com/")
	s = strings.TrimPrefix(s, "http://github.com/")
	s = strings.TrimSuffix(s, ".git")
	s = strings.Trim(s, "/")
	return s
}

func parseGitHubSlug(remote string) string {
	remote = strings.TrimSpace(remote)
	if strings.HasPrefix(remote, "git@github.com:") {
		return cleanRepoSlug(strings.TrimPrefix(remote, "git@github.com:"))
	}
	if strings.Contains(remote, "github.com/") {
		idx := strings.Index(remote, "github.com/")
		return cleanRepoSlug(remote[idx+len("github.com/"):])
	}
	return ""
}

func buildUpdateHTTPClient(cfg *config.Config, timeout time.Duration) *http.Client {
	tr := &http.Transport{
		DialContext: (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
	}
	proxyStr := ""
	if cfg != nil {
		proxyStr = strings.TrimSpace(cfg.Proxy.HTTPSProxy)
		if proxyStr == "" {
			proxyStr = strings.TrimSpace(cfg.Proxy.HTTPProxy)
		}
	}
	if proxyStr == "" {
		for _, k := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"} {
			if v := strings.TrimSpace(os.Getenv(k)); v != "" {
				proxyStr = v
				break
			}
		}
	}
	if proxyStr == "" {
		for _, port := range []int{7901, 7890, 7897, 1087} {
			addr := fmt.Sprintf("127.0.0.1:%d", port)
			if c, err := net.DialTimeout("tcp", addr, 150*time.Millisecond); err == nil {
				_ = c.Close()
				proxyStr = "http://" + addr
				break
			}
		}
	}
	if proxyStr != "" {
		if u, err := url.Parse(proxyStr); err == nil {
			tr.Proxy = http.ProxyURL(u)
		}
	} else {
		tr.Proxy = http.ProxyFromEnvironment
	}
	return &http.Client{Timeout: timeout, Transport: tr}
}

func normalizeSemver(v string) string {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "v")
	return v
}

// CheckUpdate checks GitHub Releases for a newer binary version without modifying any local files.
func CheckUpdate(ctx context.Context, cfg *config.Config, currentVersion string, checkRemote bool) UpdateInfo {
	exe, _ := os.Executable()
	exe, _ = filepath.EvalSymlinks(exe)
	repo := detectUpdateRepo(cfg)
	info := UpdateInfo{
		CurrentVersion: currentVersion,
		ExecutablePath: exe,
		ConfigPath:     cfg.ConfigPath,
		OS:             runtime.GOOS,
		Arch:           runtime.GOARCH,
	}
	if !checkRemote {
		return info
	}
	if repo == "" {
		info.Message = "当前版本暂不支持在线检查更新"
		return info
	}

	apiURL := fmt.Sprintf("https://api.github.com/repos/%s/releases/latest", repo)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		info.Message = err.Error()
		return info
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", "bot-hub/"+currentVersion)

	client := buildUpdateHTTPClient(cfg, 15*time.Second)
	resp, err := client.Do(req)
	if err != nil {
		info.Message = fmt.Sprintf("检查更新失败：%v", err)
		return info
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		info.Message = "当前已是最新版本（暂未检测到新发布）"
		return info
	}
	if resp.StatusCode != http.StatusOK {
		info.Message = fmt.Sprintf("GitHub API 返回 HTTP %d", resp.StatusCode)
		return info
	}

	var rel struct {
		TagName string `json:"tag_name"`
		HTMLURL string `json:"html_url"`
		Body    string `json:"body"`
		Assets  []struct {
			Name               string `json:"name"`
			BrowserDownloadURL string `json:"browser_download_url"`
		} `json:"assets"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rel); err != nil {
		info.Message = fmt.Sprintf("解析 Release 信息失败：%v", err)
		return info
	}

	info.LatestVersion = strings.TrimSpace(rel.TagName)
	notes := strings.TrimSpace(rel.Body)
	if len([]rune(notes)) > 400 {
		notes = string([]rune(notes)[:400]) + "…"
	}
	info.ReleaseNotes = notes

	// Match asset for current GOOS + GOARCH (e.g. bot-hub_darwin_arm64.tar.gz or bot-hub-darwin-arm64)
	wantTokens := []string{runtime.GOOS, runtime.GOARCH}
	for _, a := range rel.Assets {
		low := strings.ToLower(a.Name)
		if strings.Contains(low, wantTokens[0]) && strings.Contains(low, wantTokens[1]) &&
			!strings.HasSuffix(low, ".sha256") && !strings.HasSuffix(low, ".txt") {
			info.AssetName = a.Name
			info.DownloadURL = a.BrowserDownloadURL
			break
		}
	}

	curNorm := normalizeSemver(currentVersion)
	latNorm := normalizeSemver(info.LatestVersion)
	if latNorm != "" && latNorm != curNorm {
		info.HasUpdate = true
		info.CanAutoApply = info.DownloadURL != ""
		if info.CanAutoApply {
			info.Message = fmt.Sprintf("发现新版本 %s（升级仅替换程序二进制，绝不覆盖本地配置与数据）", info.LatestVersion)
		} else {
			info.Message = fmt.Sprintf("发现新版本 %s，但未找到匹配 %s/%s 的预编译包", info.LatestVersion, runtime.GOOS, runtime.GOARCH)
		}
	} else {
		info.Message = "当前已是最新版本"
	}
	return info
}

// ApplyUpdate downloads and atomically replaces ONLY the bot-hub binary (with .bak backup).
// Local config.toml, SQLite state, and ~/.bot-hub/ data are NEVER touched or overwritten.
func ApplyUpdate(ctx context.Context, cfg *config.Config, currentVersion string) (UpdateInfo, error) {
	info := CheckUpdate(ctx, cfg, currentVersion, true)
	if !info.HasUpdate {
		return info, fmt.Errorf("%s", info.Message)
	}
	if !info.CanAutoApply || info.DownloadURL == "" {
		return info, fmt.Errorf("%s", info.Message)
	}
	exePath := info.ExecutablePath
	if exePath == "" {
		return info, fmt.Errorf("无法定位当前可执行文件路径")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, info.DownloadURL, nil)
	if err != nil {
		return info, err
	}
	req.Header.Set("User-Agent", "bot-hub/"+currentVersion)

	client := buildUpdateHTTPClient(cfg, 180*time.Second)
	resp, err := client.Do(req)
	if err != nil {
		return info, fmt.Errorf("下载更新包失败：%w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return info, fmt.Errorf("下载更新包返回 HTTP %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 128<<20)) // 128 MB max safety cap
	if err != nil {
		return info, fmt.Errorf("读取更新包失败：%w", err)
	}

	var binData []byte
	if strings.HasSuffix(strings.ToLower(info.AssetName), ".tar.gz") || strings.HasSuffix(strings.ToLower(info.AssetName), ".tgz") {
		binData, err = extractBinaryFromTarGz(raw)
		if err != nil {
			return info, err
		}
	} else {
		binData = raw
	}

	if !looksLikeExecutable(binData) {
		return info, fmt.Errorf("校验失败：下载内容不是有效的可执行二进制文件，已中止升级")
	}

	// Atomic replacement in same directory; config.toml & state DB are completely untouched.
	dir := filepath.Dir(exePath)
	tmpNew := filepath.Join(dir, ".bot-hub.upgrade.tmp")
	bakPath := exePath + ".bak"
	if err := os.WriteFile(tmpNew, binData, 0o755); err != nil {
		return info, fmt.Errorf("写入新版本失败（请检查 %s 写权限）：%w", dir, err)
	}
	_ = os.Remove(bakPath)
	if err := os.Rename(exePath, bakPath); err != nil {
		_ = os.Remove(tmpNew)
		return info, fmt.Errorf("备份旧版本失败：%w", err)
	}
	if err := os.Rename(tmpNew, exePath); err != nil {
		_ = os.Rename(bakPath, exePath)
		return info, fmt.Errorf("替换可执行文件失败（已回滚旧版本）：%w", err)
	}

	info.Message = fmt.Sprintf("已升级到 %s（旧版本已备份至 %s，本地配置与数据完整保留）", info.LatestVersion, bakPath)
	return info, nil
}

func extractBinaryFromTarGz(raw []byte) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("解压 tar.gz 失败：%w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("读取归档失败：%w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		base := filepath.Base(hdr.Name)
		if base == "bot-hub" || strings.HasPrefix(base, "bot-hub-") || strings.HasPrefix(base, "bot-hub_") {
			return io.ReadAll(io.LimitReader(tr, 128<<20))
		}
	}
	return nil, fmt.Errorf("更新包中未找到 bot-hub 二进制文件")
}

func looksLikeExecutable(b []byte) bool {
	if len(b) < 1024*100 { // a Go binary is always > 100 KB
		return false
	}
	// Mach-O (macOS), ELF (Linux), or Fat Mach-O magic bytes
	if bytes.HasPrefix(b, []byte{0x7f, 'E', 'L', 'F'}) {
		return true
	}
	if bytes.HasPrefix(b, []byte{0xcf, 0xfa, 0xed, 0xfe}) ||
		bytes.HasPrefix(b, []byte{0xfe, 0xed, 0xfa, 0xcf}) ||
		bytes.HasPrefix(b, []byte{0xca, 0xfe, 0xba, 0xbe}) {
		return true
	}
	return false
}

// ScheduleDaemonRestart restarts the macOS LaunchAgent asynchronously after a short delay
// so an in-flight HTTP response can finish cleanly before the process exits.
func ScheduleDaemonRestart() {
	if !IsLoaded() {
		return
	}
	go func() {
		time.Sleep(800 * time.Millisecond)
		target := uidDomain() + "/" + config.LaunchdLabel
		_ = exec.Command("launchctl", "kickstart", "-k", target).Run()
	}()
}
