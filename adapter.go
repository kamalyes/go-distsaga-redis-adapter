/*
 * @Author: kamalyes 501893067@qq.com
 * @Date: 2023-09-25 10:22:08
 * @LastEditors: kamalyes 501893067@qq.com
 * @LastEditTime: 2026-06-09 12:54:02
 * @FilePath: \go-distsaga-redis-adapter\adapter.go
 * @Description: 基于 Redis 的分布式事务存储适配器，实现 FullStoreAdapter 接口
 *
 * Copyright (c) 2026 by kamalyes, All Rights Reserved.
 */
package redisadapter

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/kamalyes/go-distsaga"
	"github.com/kamalyes/go-logger"
	"github.com/redis/go-redis/v9"
)

// 编译时检查 RedisAdapter 实现了 distsaga.FullStoreAdapter 接口
var _ distsaga.FullStoreAdapter = (*RedisAdapter)(nil)

const (
	defaultKeyPrefix = "distsaga:tx:"
	defaultChannel   = "distsaga:events"
)

// RedisAdapter 基于 Redis 的事务存储适配器
// 使用 Redis Hash 存储事务数据，支持分布式场景
type RedisAdapter struct {
	client redis.Cmdable
	prefix string
	logger logger.ILogger
}

// New 创建 Redis 适配器
// client: go-redis 客户端实例
// opts: 可选配置
func New(client redis.Cmdable, opts ...Option) *RedisAdapter {
	a := &RedisAdapter{
		client: client,
		prefix: defaultKeyPrefix,
		logger: logger.NewEmptyLogger(),
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// key 生成 Redis key
func (a *RedisAdapter) key(txID string) string {
	return a.prefix + txID
}

// SaveTransaction 保存事务到 Redis
// 使用 JSON 序列化存储，事务 ID 重复时返回 ErrDuplicateOperation
func (a *RedisAdapter) SaveTransaction(ctx context.Context, tx *distsaga.Transaction) error {
	return a.saveTx(ctx, tx)
}

// LoadTransaction 从 Redis 加载事务
func (a *RedisAdapter) LoadTransaction(ctx context.Context, txID string) (*distsaga.Transaction, error) {
	return a.loadTx(ctx, txID)
}

// UpdateTransactionState 更新 Redis 中的事务状态
func (a *RedisAdapter) UpdateTransactionState(ctx context.Context, txID string, state distsaga.TxState, updates map[string]interface{}) error {
	return a.updateState(ctx, txID, state, updates)
}

// DeleteTransaction 从 Redis 删除事务
func (a *RedisAdapter) DeleteTransaction(ctx context.Context, txID string) error {
	return a.deleteTx(ctx, txID)
}

// SaveTransactionWithCtx 带上下文保存事务
func (a *RedisAdapter) SaveTransactionWithCtx(ctx context.Context, tx *distsaga.Transaction) error {
	return a.SaveTransaction(ctx, tx)
}

// LoadTransactionWithCtx 带上下文加载事务
func (a *RedisAdapter) LoadTransactionWithCtx(ctx context.Context, txID string) (*distsaga.Transaction, error) {
	return a.LoadTransaction(ctx, txID)
}

// UpdateTransactionStateWithCtx 带上下文更新事务状态
func (a *RedisAdapter) UpdateTransactionStateWithCtx(ctx context.Context, txID string, state distsaga.TxState, updates map[string]interface{}) error {
	return a.UpdateTransactionState(ctx, txID, state, updates)
}

// DeleteTransactionWithCtx 带上下文删除事务
func (a *RedisAdapter) DeleteTransactionWithCtx(ctx context.Context, txID string) error {
	return a.DeleteTransaction(ctx, txID)
}

// LoadByState 按状态加载事务列表
// 使用 SCAN 遍历匹配前缀的 key，然后反序列化并过滤状态
func (a *RedisAdapter) LoadByState(ctx context.Context, state distsaga.TxState, limit int) ([]*distsaga.Transaction, error) {
	a.logger.Infof("[RedisAdapter] LoadByState: state=%s, limit=%d", state, limit)

	var result []*distsaga.Transaction
	var cursor uint64
	matchPattern := a.prefix + "*"

	for {
		var keys []string
		var err error
		keys, cursor, err = a.client.Scan(ctx, cursor, matchPattern, 100).Result()
		if err != nil {
			a.logger.Errorf("[RedisAdapter] LoadByState.Scan failed: %v", err)
			return nil, distsaga.WrapAdapterError("LoadByState.Scan", err)
		}

		for _, key := range keys {
			if limit > 0 && len(result) >= limit {
				a.logger.Infof("[RedisAdapter] LoadByState: reached limit %d, returning %d transactions", limit, len(result))
				return result, nil
			}
			val, err := a.client.Get(ctx, key).Bytes()
			if err != nil {
				if err == redis.Nil {
					continue
				}
				a.logger.Errorf("[RedisAdapter] LoadByState.Get failed: key=%s, err=%v", key, err)
				return nil, distsaga.WrapAdapterError("LoadByState.Get", err)
			}
			var tx distsaga.Transaction
			if err := json.Unmarshal(val, &tx); err != nil {
				a.logger.Warnf("[RedisAdapter] LoadByState.Unmarshal skipped: key=%s, err=%v", key, err)
				continue
			}
			if tx.State == state {
				result = append(result, &tx)
			}
		}

		if cursor == 0 {
			break
		}
	}

	a.logger.Infof("[RedisAdapter] LoadByState: found %d transactions with state=%s", len(result), state)
	return result, nil
}

// ==================== 内部方法 ====================

func (a *RedisAdapter) saveTx(ctx context.Context, tx *distsaga.Transaction) error {
	data, err := json.Marshal(tx)
	if err != nil {
		a.logger.Errorf("[RedisAdapter] SaveTransaction.Marshal failed: txID=%s, err=%v", tx.ID, err)
		return distsaga.WrapAdapterError("SaveTransaction.Marshal", err)
	}

	key := a.key(tx.ID)
	// 使用 SET NX 保证幂等性，避免重复写入
	ok, err := a.client.SetNX(ctx, key, data, 0).Result()
	if err != nil {
		a.logger.Errorf("[RedisAdapter] SaveTransaction.SetNX failed: txID=%s, err=%v", tx.ID, err)
		return distsaga.WrapAdapterError("SaveTransaction.SetNX", err)
	}
	if !ok {
		a.logger.Warnf("[RedisAdapter] SaveTransaction: duplicate txID=%s, key=%s", tx.ID, key)
		return fmt.Errorf("%w: transaction %s already exists", distsaga.ErrDuplicateOperation, tx.ID)
	}
	a.logger.Infof("[RedisAdapter] SaveTransaction: txID=%s, name=%s, mode=%s, state=%s", tx.ID, tx.Name, tx.Mode, tx.State)
	return nil
}

func (a *RedisAdapter) loadTx(ctx context.Context, txID string) (*distsaga.Transaction, error) {
	val, err := a.client.Get(ctx, a.key(txID)).Bytes()
	if err != nil {
		if err == redis.Nil {
			a.logger.Warnf("[RedisAdapter] LoadTransaction: not found txID=%s", txID)
			return nil, fmt.Errorf("%w: %s", distsaga.ErrTransactionNotFound, txID)
		}
		a.logger.Errorf("[RedisAdapter] LoadTransaction.Get failed: txID=%s, err=%v", txID, err)
		return nil, distsaga.WrapAdapterError("LoadTransaction.Get", err)
	}
	var tx distsaga.Transaction
	if err := json.Unmarshal(val, &tx); err != nil {
		a.logger.Errorf("[RedisAdapter] LoadTransaction.Unmarshal failed: txID=%s, err=%v", txID, err)
		return nil, distsaga.WrapAdapterError("LoadTransaction.Unmarshal", err)
	}
	a.logger.Infof("[RedisAdapter] LoadTransaction: txID=%s, name=%s, state=%s", tx.ID, tx.Name, tx.State)
	return &tx, nil
}

func (a *RedisAdapter) updateState(ctx context.Context, txID string, state distsaga.TxState, updates map[string]interface{}) error {
	tx, err := a.loadTx(ctx, txID)
	if err != nil {
		return err
	}
	if err := tx.TransitionTo(state); err != nil {
		a.logger.Errorf("[RedisAdapter] UpdateTransactionState.TransitionTo failed: txID=%s, from=%s, to=%s, err=%v", txID, tx.State, state, err)
		return err
	}
	if tx.Payload == nil {
		tx.Payload = make(map[string]interface{})
	}
	for k, v := range updates {
		tx.Payload[k] = v
	}
	tx.UpdatedAt = time.Now()
	if state.IsFinal() {
		now := time.Now()
		tx.FinishedAt = &now
	}

	data, err := json.Marshal(tx)
	if err != nil {
		a.logger.Errorf("[RedisAdapter] UpdateTransactionState.Marshal failed: txID=%s, err=%v", txID, err)
		return distsaga.WrapAdapterError("UpdateTransactionState.Marshal", err)
	}
	if err := a.client.Set(ctx, a.key(txID), data, 0).Err(); err != nil {
		a.logger.Errorf("[RedisAdapter] UpdateTransactionState.Set failed: txID=%s, err=%v", txID, err)
		return distsaga.WrapAdapterError("UpdateTransactionState.Set", err)
	}
	a.logger.Infof("[RedisAdapter] UpdateTransactionState: txID=%s, state=%s, updates=%v", txID, state, updates)
	return nil
}

func (a *RedisAdapter) deleteTx(ctx context.Context, txID string) error {
	if err := a.client.Del(ctx, a.key(txID)).Err(); err != nil {
		a.logger.Errorf("[RedisAdapter] DeleteTransaction.Del failed: txID=%s, err=%v", txID, err)
		return distsaga.WrapAdapterError("DeleteTransaction.Del", err)
	}
	a.logger.Infof("[RedisAdapter] DeleteTransaction: txID=%s", txID)
	return nil
}

// SetTTL 为事务设置过期时间（Redis 专用扩展方法）
func (a *RedisAdapter) SetTTL(ctx context.Context, txID string, ttl time.Duration) error {
	if err := a.client.Expire(ctx, a.key(txID), ttl).Err(); err != nil {
		a.logger.Errorf("[RedisAdapter] SetTTL failed: txID=%s, ttl=%v, err=%v", txID, ttl, err)
		return distsaga.WrapAdapterError("SetTTL", err)
	}
	a.logger.Infof("[RedisAdapter] SetTTL: txID=%s, ttl=%v", txID, ttl)
	return nil
}

// GetTTL 获取事务剩余过期时间（Redis 专用扩展方法）
func (a *RedisAdapter) GetTTL(ctx context.Context, txID string) (time.Duration, error) {
	d, err := a.client.TTL(ctx, a.key(txID)).Result()
	if err != nil {
		a.logger.Errorf("[RedisAdapter] GetTTL failed: txID=%s, err=%v", txID, err)
		return 0, distsaga.WrapAdapterError("GetTTL", err)
	}
	a.logger.Infof("[RedisAdapter] GetTTL: txID=%s, ttl=%v", txID, d)
	return d, nil
}

// CountByState 统计指定状态的事务数量（Redis 专用扩展方法）
func (a *RedisAdapter) CountByState(ctx context.Context, state distsaga.TxState) (int, error) {
	txs, err := a.LoadByState(ctx, state, 0)
	if err != nil {
		return 0, err
	}
	count := len(txs)
	a.logger.Infof("[RedisAdapter] CountByState: state=%s, count=%d", state, count)
	return count, nil
}

// parseLimit 辅助函数：解析 limit 参数
func parseLimit(limit int) string {
	if limit <= 0 {
		return "0"
	}
	return strconv.Itoa(limit)
}
