package store

import (
	"fmt"
	"time"
)

// 审查专用。有意独立于执行记录、托管草稿和聊天记忆，后续刷新不改动原消息。
const reviewCardSchema = `CREATE TABLE IF NOT EXISTS feishu_review (
	bot_id TEXT NOT NULL DEFAULT '',chat_id TEXT NOT NULL DEFAULT '',message_id TEXT NOT NULL DEFAULT '',
	source TEXT NOT NULL DEFAULT '',root_id TEXT NOT NULL DEFAULT '',parent_id TEXT NOT NULL DEFAULT '',thread_id TEXT NOT NULL DEFAULT '',
	is_card INTEGER NOT NULL DEFAULT 0,card_text TEXT NOT NULL DEFAULT '',updated_ms INTEGER NOT NULL DEFAULT 0,
	attempts INTEGER NOT NULL DEFAULT 0,next_at INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY(bot_id,chat_id,message_id)
)`

type ReviewLink struct {
	BotID, ChatID, MessageID, Source string
	RootID, ParentID, ThreadID       string
	Card                             bool
}

func (s *Store) TrackReview(link ReviewLink) error {
	if link.MessageID == "" || link.ChatID == "" || (!link.Card && link.RootID == "" && link.ParentID == "" && link.ThreadID == "") {
		return nil
	}
	var next int64
	if link.Card {
		next = time.Now().Unix()
	}
	_, err := s.db.Exec(`INSERT INTO feishu_review(bot_id,chat_id,message_id,source,root_id,parent_id,thread_id,is_card,next_at)
		VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(bot_id,chat_id,message_id) DO UPDATE SET
		root_id=coalesce(nullif(excluded.root_id,''),root_id),parent_id=coalesce(nullif(excluded.parent_id,''),parent_id),
		thread_id=coalesce(nullif(excluded.thread_id,''),thread_id),
		source=CASE WHEN excluded.source='personal' THEN 'personal' ELSE source END,
		next_at=CASE WHEN is_card=0 THEN excluded.next_at ELSE next_at END,is_card=max(is_card,excluded.is_card)`,
		link.BotID, link.ChatID, link.MessageID, link.Source, link.RootID, link.ParentID, link.ThreadID, link.Card, next)
	return err
}

// 已经有可用正文的旧消息不做全库重拉。仅将已知的飞书占位提示加入一次性补录队列。
func (s *Store) QueueReviewCards() error {
	_, err := s.db.Exec(`INSERT OR IGNORE INTO feishu_review(bot_id,chat_id,message_id,source,is_card,next_at)
		SELECT bot_id,chat_id,trigger_message_id,source,1,unixepoch()
		FROM (` + allReview + `) WHERE trigger_message_id GLOB 'om_*' AND chat_id GLOB 'oc_*'
		AND (trim(trigger_text) LIKE '请升级至最新版本客户端%查看内容%' OR trim(trigger_text) LIKE 'Please upgrade to the latest version%')`)
	return err
}

func (s *Store) DueReviewCards() ([]ReviewLink, error) {
	rows, err := s.db.Query(`SELECT bot_id,chat_id,message_id,source FROM feishu_review WHERE next_at>0 AND next_at<=unixepoch() AND is_card=1 ORDER BY next_at LIMIT 25`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var links []ReviewLink
	for rows.Next() {
		var link ReviewLink
		if err = rows.Scan(&link.BotID, &link.ChatID, &link.MessageID, &link.Source); err != nil {
			return nil, err
		}
		links = append(links, link)
	}
	return links, rows.Err()
}

func (s *Store) ReviewCardForRecord(botID, recordID string) (ReviewLink, error) {
	var link ReviewLink
	err := s.db.QueryRow(`SELECT c.bot_id,c.chat_id,c.message_id,c.source FROM feishu_review c JOIN (`+allReview+`) r
		ON r.bot_id=c.bot_id AND c.chat_id IN (r.chat_id,'dt:'||r.chat_id) AND r.trigger_message_id=c.message_id
		WHERE c.bot_id=? AND r.record_id=? AND c.is_card=1`, botID, recordID).Scan(&link.BotID, &link.ChatID, &link.MessageID, &link.Source)
	return link, err
}

// 失败保留上一次可读正文。自动刷新次数持久化，重启或手动刷新不会反复重置预算。
func (s *Store) SaveReviewCard(link ReviewLink, text string, updatedMS int64, auto, finished bool) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	changed := false
	if text != "" {
		res, e := tx.Exec(`UPDATE feishu_review SET card_text=?,updated_ms=?,
			root_id=coalesce(nullif(?,''),root_id),parent_id=coalesce(nullif(?,''),parent_id),thread_id=coalesce(nullif(?,''),thread_id)
			WHERE bot_id=? AND chat_id=? AND message_id=? AND is_card=1 AND updated_ms<=?
			AND (card_text<>? OR updated_ms<>?)`, text, updatedMS, link.RootID, link.ParentID, link.ThreadID, link.BotID, link.ChatID, link.MessageID, updatedMS, text, updatedMS)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil {
			return e
		}
		changed = n > 0
	}
	if auto {
		_, err = tx.Exec(`UPDATE feishu_review SET attempts=attempts+1,
			next_at=CASE WHEN ? OR attempts>=7 THEN 0 ELSE unixepoch()+
				CASE WHEN ? OR attempts=0 THEN 20 WHEN attempts=1 THEN 40 WHEN attempts=2 THEN 90 WHEN attempts=3 THEN 180 WHEN attempts=4 THEN 300 WHEN attempts=5 THEN 600 ELSE 900 END END
			WHERE bot_id=? AND chat_id=? AND message_id=? AND is_card=1`, finished, changed, link.BotID, link.ChatID, link.MessageID)
		if err != nil {
			return fmt.Errorf("更新卡片刷新计划: %w", err)
		}
	}
	if err = tx.Commit(); err == nil && changed {
		s.Publish("message_updated", link.MessageID)
	}
	return err
}

// 仅查询对话审查时覆盖卡片的展示正文，同一机器人、同一会话下按根消息聚合。
const reviewDisplay = `, displayed AS (
	SELECT r.*,coalesce(nullif(c.card_text,''),r.trigger_text) display_text,coalesce(c.is_card,0) is_card,
		CASE WHEN c.card_text<>'' AND c.card_text<>r.trigger_text AND c.card_text<>'消息已撤回'
			AND trim(r.trigger_text) NOT LIKE '请升级至最新版本客户端%查看内容%'
			AND trim(r.trigger_text) NOT LIKE 'Please upgrade to the latest version%'
			AND r.trigger_text<>'[非文本消息]' THEN r.trigger_text ELSE '' END initial_text,
		coalesce(c.updated_ms,0)/1000.0 card_updated_at,coalesce(nullif(c.root_id,''),nullif(c.parent_id,''),r.trigger_message_id) topic_root,
		coalesce(c.thread_id,'') thread_id,
		(coalesce(c.root_id,'')<>'' OR coalesce(c.parent_id,'')<>'' OR coalesce(c.thread_id,'')<>'' OR EXISTS (
			SELECT 1 FROM feishu_review f WHERE f.bot_id=r.bot_id AND f.chat_id IN (r.chat_id,'dt:'||r.chat_id)
			AND f.root_id=r.trigger_message_id AND f.root_id<>'')) has_topic
	FROM review r LEFT JOIN feishu_review c ON c.bot_id=r.bot_id AND c.chat_id IN (r.chat_id,'dt:'||r.chat_id) AND c.message_id=r.trigger_message_id
) `
