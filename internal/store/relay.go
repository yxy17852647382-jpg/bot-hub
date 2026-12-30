package store

// 每个机器人由自己的主人在当前群显式加入。重新绑定账号或主人后需重新确认。
func (s *Store) BindRelay(platform, chat, bot, app, owner string, join bool) error {
	if !join {
		_, err := s.db.Exec("DELETE FROM relay_bindings WHERE platform=? AND chat_id=? AND bot_id=?", platform, chat, bot)
		return err
	}
	_, err := s.db.Exec("INSERT OR REPLACE INTO relay_bindings(platform,chat_id,bot_id,app_id,owner_id) VALUES (?,?,?,?,?)", platform, chat, bot, app, owner)
	return err
}

func (s *Store) RelayBound(platform, chat, bot, app, owner string) bool {
	var n int
	return s.db.QueryRow("SELECT 1 FROM relay_bindings WHERE platform=? AND chat_id=? AND bot_id=? AND app_id=? AND owner_id=?", platform, chat, bot, app, owner).Scan(&n) == nil
}

// 只持久化任务关联与状态。各执行者的工具材料不落入其他机器人的会话。
func (s *Store) BeginRelay(work, src, chat, mid, peer string) bool {
	result, err := s.db.Exec(`INSERT OR IGNORE INTO relay_requests(work_id,source_id,chat_id,message_id,target_id,status,updated_at) VALUES(?,?,?,?,?,'running',?)`, work, src, chat, mid, peer, nowFloat())
	if err != nil {
		return false
	}
	n, err := result.RowsAffected()
	return err == nil && n == 1
}
func (s *Store) EndRelay(work, mid, peer, status string) error {
	_, err := s.db.Exec(`UPDATE relay_requests SET status=?,updated_at=? WHERE work_id=? AND message_id=? AND target_id=? AND status='running'`, status, nowFloat(), work, mid, peer)
	return err
}
