-- ReapExecutions 的过期条件是 OR 两臂：PostgreSQL 的部分索引谓词必须被查询
-- 顶层合取蕴含，嵌在 OR 里无法证明（消融实验确认：OR 结构下普通/部分索引都
-- 不会被选用，20 万行顺序扫描 410ms，压测 P0-7c 证据）。ReapExecutions 拆为
-- 两条单臂查询后各走本迁移的一个部分索引。
CREATE INDEX IF NOT EXISTS builds_reap_lease ON builds (lease_until)
    WHERE execution_owner IS NOT NULL AND NOT publishing;
CREATE INDEX IF NOT EXISTS builds_reap_deadline ON builds (deadline_at)
    WHERE execution_owner IS NULL AND state='queued' AND NOT publishing;
