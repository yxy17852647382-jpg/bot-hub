package config

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// 所有未自定义的机器人共用这一份默认角色，控制台和执行器读取同一内容。
const DefaultRolePrompt = `你是协作助手，负责解答问题、整理材料、核实信息和提供建议。`

func (b BotConfig) customRole() string {
	if b.RolePrompt != nil {
		return strings.TrimSpace(*b.RolePrompt)
	}
	return b.role
}

func (b BotConfig) RoleText() string {
	if role := b.customRole(); role != "" {
		return role
	}
	return DefaultRolePrompt
}

// 角色固定在当前安装的机器人目录，禁止从自定义执行目录或符号链接取角色。
func (c *Config) rolePath(id string) (string, error) {
	if id == "" || id != SanitizeBotID(id) || c.Service.BotHubRoot == "" {
		return "", errors.New("无效的机器人角色目录")
	}
	dir := filepath.Join(c.Service.BotHubRoot, "bots", id)
	path := filepath.Join(dir, "ROLE.md")
	for _, part := range []string{filepath.Dir(dir), dir, path} {
		info, err := os.Lstat(part)
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return "", err
		}
		if part == path && !info.Mode().IsRegular() || part != path && !info.IsDir() {
			return "", fmt.Errorf("机器人 %s 的角色路径不是普通文件或目录", id)
		}
	}
	return path, nil
}

// 旧版内联角色仅在文件不存在时用于一次性迁移。普通只读加载不改磁盘。
func (c *Config) loadRoles() (bool, error) {
	migrate := false
	for i := range c.Bots {
		b := &c.Bots[i]
		migrate = migrate || b.RolePrompt != nil
		path, err := c.rolePath(b.BotID)
		if err != nil {
			return false, err
		}
		text, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return false, err
		}
		b.role = strings.TrimSpace(string(text))
		b.RolePrompt = nil
	}
	return migrate, nil
}

func (c *Config) writeRole(b *BotConfig, text string) error {
	path, err := c.rolePath(b.BotID)
	if err != nil {
		return err
	}
	text = strings.TrimSpace(text)
	if text == DefaultRolePrompt {
		text = ""
	}
	if text == "" {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	} else {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
		if err := writeConfigBytesAtomic(path, []byte(text+"\n")); err != nil {
			return err
		}
	}
	b.role = text
	b.RolePrompt = nil
	return nil
}

// 编辑角色只更新该机器人的私有文件，不重写主配置。
func (c *Config) SaveRole(id, text string) error {
	ioMu.Lock()
	defer ioMu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	return withConfigFileLock(c.ConfigPath, func() error {
		latest, err := c.buildCandidateFromDiskOrMemLocked(c.ConfigPath)
		if err != nil {
			return err
		}
		current, ok := latest.BotByID(id)
		if !ok || current.BotID != id || latest.Service.BotHubRoot != c.Service.BotHubRoot {
			return errors.New("机器人或数据目录已变更，请重新加载配置")
		}
		for i := range c.Bots {
			b := &c.Bots[i]
			if b.BotID == id && b.AppID != "" && current.AppID == b.AppID && current.Platform == b.Platform {
				return c.writeRole(b, text)
			}
		}
		return errors.New("机器人身份已变化，请重新加载配置")
	})
}

// 切换角色后不复用包含旧角色指令的引擎会话，保留已有的用户可见历史。
func (bot BotConfig) RoleKey() string {
	if role := bot.RoleText(); role != "" {
		return fmt.Sprintf("%x", sha256.Sum256([]byte("scoped-role-v2\x00"+bot.Name+"\x00"+role)))
	}
	return ""
}
