/*
 * @Author: kamalyes 501893067@qq.com
 * @Date: 2026-05-25 10:22:08
 * @LastEditors: kamalyes 501893067@qq.com
 * @LastEditTime: 2026-06-09 12:21:56
 * @FilePath: \go-distsaga-redis-adapter\adapter_test.go
 * @Description: Redis 适配器测试 - 使用 miniredis 模拟 Redis 服务器
 *
 * Copyright (c) 2026 by kamalyes, All Rights Reserved.
 */
package redisadapter

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/kamalyes/go-distsaga"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupTestRedis 创建测试用的 Redis 客户端和 miniredis 实例
func setupTestRedis(t *testing.T) (*redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)

	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})

	t.Cleanup(func() {
		client.Close()
		mr.Close()
	})

	return client, mr
}

func TestRedisAdapter_ImplementsFullStoreAdapter(t *testing.T) {
	t.Run("RedisAdapter 实现 FullStoreAdapter", func(t *testing.T) {
		client, _ := setupTestRedis(t)
		adapter := New(client)
		var _ distsaga.FullStoreAdapter = adapter
	})
}

func TestRedisAdapter_SaveAndLoad(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client)

	t.Run("保存和加载事务", func(t *testing.T) {
		tx := distsaga.NewTransaction("test-saga", distsaga.ModeSaga)

		err := adapter.SaveTransaction(ctx, tx)
		require.NoError(t, err)

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, tx.ID, loaded.ID)
		assert.Equal(t, tx.Name, loaded.Name)
		assert.Equal(t, tx.Mode, loaded.Mode)
		assert.Equal(t, tx.State, loaded.State)
	})

	t.Run("加载不存在的事务", func(t *testing.T) {
		_, err := adapter.LoadTransaction(ctx, "nonexistent")
		assert.Error(t, err)
		assert.ErrorIs(t, err, distsaga.ErrTransactionNotFound)
	})

	t.Run("重复保存事务", func(t *testing.T) {
		tx := distsaga.NewTransaction("dup-test", distsaga.ModeSaga)
		err := adapter.SaveTransaction(ctx, tx)
		require.NoError(t, err)

		err = adapter.SaveTransaction(ctx, tx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, distsaga.ErrDuplicateOperation)
	})
}

func TestRedisAdapter_UpdateTransactionState(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client)

	t.Run("更新事务状态", func(t *testing.T) {
		tx := distsaga.NewTransaction("update-test", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		err := adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateRunning, nil)
		require.NoError(t, err)

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, distsaga.StateRunning, loaded.State)
	})

	t.Run("更新不存在的事务", func(t *testing.T) {
		err := adapter.UpdateTransactionState(ctx, "nonexistent", distsaga.StateRunning, nil)
		assert.Error(t, err)
		assert.ErrorIs(t, err, distsaga.ErrTransactionNotFound)
	})

	t.Run("更新事务状态并附加数据", func(t *testing.T) {
		tx := distsaga.NewTransaction("payload-test", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		updates := map[string]interface{}{"key": "value"}
		err := adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateRunning, updates)
		require.NoError(t, err)

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, distsaga.StateRunning, loaded.State)
		assert.Equal(t, "value", loaded.Payload["key"])
	})

	t.Run("非法状态转换返回错误", func(t *testing.T) {
		tx := distsaga.NewTransaction("invalid-trans", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		err := adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateCommitted, nil)
		assert.Error(t, err)
		assert.ErrorIs(t, err, distsaga.ErrStateTransition)
	})
}

func TestRedisAdapter_DeleteTransaction(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client)

	t.Run("删除事务", func(t *testing.T) {
		tx := distsaga.NewTransaction("del-test", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		err := adapter.DeleteTransaction(ctx, tx.ID)
		require.NoError(t, err)

		_, err = adapter.LoadTransaction(ctx, tx.ID)
		assert.Error(t, err)
		assert.ErrorIs(t, err, distsaga.ErrTransactionNotFound)
	})

	t.Run("删除不存在的事务（不报错）", func(t *testing.T) {
		err := adapter.DeleteTransaction(ctx, "nonexistent")
		assert.NoError(t, err)
	})
}

func TestRedisAdapter_LoadByState(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client)

	t.Run("按状态加载事务", func(t *testing.T) {
		tx1 := distsaga.NewTransaction("pending-1", distsaga.ModeSaga)
		tx2 := distsaga.NewTransaction("pending-2", distsaga.ModeSaga)
		tx3 := distsaga.NewTransaction("running-1", distsaga.ModeSaga)
		tx3.State = distsaga.StateRunning

		require.NoError(t, adapter.SaveTransaction(ctx, tx1))
		require.NoError(t, adapter.SaveTransaction(ctx, tx2))
		require.NoError(t, adapter.SaveTransaction(ctx, tx3))

		pendingTxs, err := adapter.LoadByState(ctx, distsaga.StatePending, 0)
		require.NoError(t, err)
		assert.Len(t, pendingTxs, 2)

		runningTxs, err := adapter.LoadByState(ctx, distsaga.StateRunning, 0)
		require.NoError(t, err)
		assert.Len(t, runningTxs, 1)
	})

	t.Run("按状态加载事务（限制数量）", func(t *testing.T) {
		adapter := New(client, WithKeyPrefix("distsaga:limit:"))
		for i := 0; i < 5; i++ {
			tx := distsaga.NewTransaction("limit-test", distsaga.ModeSaga)
			require.NoError(t, adapter.SaveTransaction(ctx, tx))
		}

		txs, err := adapter.LoadByState(ctx, distsaga.StatePending, 3)
		require.NoError(t, err)
		assert.Len(t, txs, 3)
	})

	t.Run("按状态加载空结果", func(t *testing.T) {
		adapter := New(client, WithKeyPrefix("distsaga:empty:"))
		txs, err := adapter.LoadByState(ctx, distsaga.StateCommitted, 0)
		require.NoError(t, err)
		assert.Len(t, txs, 0)
	})
}

func TestRedisAdapter_WithCtx(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client)

	t.Run("SaveTransactionWithCtx", func(t *testing.T) {
		tx := distsaga.NewTransaction("ctx-save", distsaga.ModeSaga)
		err := adapter.SaveTransactionWithCtx(ctx, tx)
		require.NoError(t, err)
	})

	t.Run("LoadTransactionWithCtx", func(t *testing.T) {
		tx := distsaga.NewTransaction("ctx-load", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransactionWithCtx(ctx, tx))

		loaded, err := adapter.LoadTransactionWithCtx(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, tx.ID, loaded.ID)
	})

	t.Run("UpdateTransactionStateWithCtx", func(t *testing.T) {
		tx := distsaga.NewTransaction("ctx-update", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransactionWithCtx(ctx, tx))

		err := adapter.UpdateTransactionStateWithCtx(ctx, tx.ID, distsaga.StateRunning, nil)
		require.NoError(t, err)
	})

	t.Run("DeleteTransactionWithCtx", func(t *testing.T) {
		tx := distsaga.NewTransaction("ctx-delete", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransactionWithCtx(ctx, tx))

		err := adapter.DeleteTransactionWithCtx(ctx, tx.ID)
		require.NoError(t, err)
	})
}

func TestRedisAdapter_TTL(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client)

	t.Run("SetTTL 和 GetTTL", func(t *testing.T) {
		tx := distsaga.NewTransaction("ttl-test", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		ttl := 10 * time.Minute
		err := adapter.SetTTL(ctx, tx.ID, ttl)
		require.NoError(t, err)

		gotTTL, err := adapter.GetTTL(ctx, tx.ID)
		require.NoError(t, err)
		assert.True(t, gotTTL > 0, "TTL should be positive")
	})
}

func TestRedisAdapter_CountByState(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client, WithKeyPrefix("distsaga:count:"))

	t.Run("统计指定状态的事务数量", func(t *testing.T) {
		for i := 0; i < 3; i++ {
			tx := distsaga.NewTransaction("count-test", distsaga.ModeSaga)
			require.NoError(t, adapter.SaveTransaction(ctx, tx))
		}

		count, err := adapter.CountByState(ctx, distsaga.StatePending)
		require.NoError(t, err)
		assert.Equal(t, 3, count)
	})
}

func TestRedisAdapter_WithKeyPrefix(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)

	t.Run("自定义 key 前缀", func(t *testing.T) {
		adapter := New(client, WithKeyPrefix("custom:prefix:"))
		tx := distsaga.NewTransaction("prefix-test", distsaga.ModeSaga)

		err := adapter.SaveTransaction(ctx, tx)
		require.NoError(t, err)

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, tx.ID, loaded.ID)

		// 验证 key 前缀
		val, err := client.Get(ctx, "custom:prefix:"+tx.ID).Result()
		require.NoError(t, err)
		assert.NotEmpty(t, val)
	})
}

func TestRedisAdapter_MultipleModes(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	adapter := New(client, WithKeyPrefix("distsaga:modes:"))

	t.Run("SAGA 模式事务完整生命周期", func(t *testing.T) {
		tx := distsaga.NewTransaction("saga-lifecycle", distsaga.ModeSaga)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateRunning, nil))
		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateCommitted, nil))

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, distsaga.StateCommitted, loaded.State)
		assert.True(t, loaded.IsFinal())
	})

	t.Run("TCC 模式事务完整生命周期", func(t *testing.T) {
		tx := distsaga.NewTransaction("tcc-lifecycle", distsaga.ModeTCC)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateTrying, nil))
		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateConfirming, nil))
		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateCommitted, nil))

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, distsaga.StateCommitted, loaded.State)
	})

	t.Run("XA 模式事务完整生命周期", func(t *testing.T) {
		tx := distsaga.NewTransaction("xa-lifecycle", distsaga.ModeXA)
		require.NoError(t, adapter.SaveTransaction(ctx, tx))

		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StatePreparing, nil))
		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StatePrepared, nil))
		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateCommitting, nil))
		require.NoError(t, adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateCommitted, nil))

		loaded, err := adapter.LoadTransaction(ctx, tx.ID)
		require.NoError(t, err)
		assert.Equal(t, distsaga.StateCommitted, loaded.State)
	})
}
