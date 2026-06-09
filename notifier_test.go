/*
 * @Author: kamalyes 501893067@qq.com
 * @Date: 2026-05-25 10:22:08
 * @LastEditors: kamalyes 501893067@qq.com
 * @LastEditTime: 2026-06-09 12:23:16
 * @FilePath: \go-distsaga-redis-adapter\notifier_test.go
 * @Description: Redis 通知器测试 - 使用 miniredis 模拟 Redis Pub/Sub
 *
 * Copyright (c) 2026 by kamalyes, All Rights Reserved.
 */
package redisadapter

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/kamalyes/go-distsaga"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRedisNotifier_ImplementsTransactionNotifier(t *testing.T) {
	t.Run("RedisNotifier 实现 TransactionNotifier", func(t *testing.T) {
		client, _ := setupTestRedis(t)
		notifier := NewNotifier(client)
		var _ distsaga.TransactionNotifier = notifier
	})
}

func TestRedisNotifier_Publish(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	notifier := NewNotifier(client)

	t.Run("发布事务事件", func(t *testing.T) {
		event := &distsaga.TransactionEvent{
			TxID:      "tx-001",
			TxName:    "order-create",
			Mode:      distsaga.ModeSaga,
			EventType: distsaga.EventTransactionCommitted,
			State:     distsaga.StateCommitted,
		}
		err := notifier.Publish(ctx, event)
		require.NoError(t, err)
	})
}

func TestRedisNotifier_PublishAndSubscribe(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	notifier := NewNotifier(client)

	t.Run("发布和订阅事件", func(t *testing.T) {
		var receivedEvents []*distsaga.TransactionEvent
		var mu sync.Mutex

		err := notifier.Subscribe(ctx, func(_ context.Context, event *distsaga.TransactionEvent) error {
			mu.Lock()
			defer mu.Unlock()
			receivedEvents = append(receivedEvents, event)
			return nil
		})
		require.NoError(t, err)

		// 等待订阅就绪
		time.Sleep(100 * time.Millisecond)

		event := &distsaga.TransactionEvent{
			TxID:      "tx-002",
			TxName:    "order-create",
			Mode:      distsaga.ModeSaga,
			EventType: distsaga.EventTransactionRunning,
			State:     distsaga.StateRunning,
		}
		err = notifier.Publish(ctx, event)
		require.NoError(t, err)

		// 等待事件传播
		time.Sleep(200 * time.Millisecond)

		mu.Lock()
		assert.Len(t, receivedEvents, 1)
		if len(receivedEvents) > 0 {
			assert.Equal(t, "tx-002", receivedEvents[0].TxID)
			assert.Equal(t, distsaga.EventTransactionRunning, receivedEvents[0].EventType)
		}
		mu.Unlock()
	})
}

func TestRedisNotifier_Unsubscribe(t *testing.T) {
	client, _ := setupTestRedis(t)
	notifier := NewNotifier(client)

	t.Run("取消订阅", func(t *testing.T) {
		err := notifier.Unsubscribe()
		assert.NoError(t, err)
	})
}

func TestRedisNotifier_Close(t *testing.T) {
	client, _ := setupTestRedis(t)
	notifier := NewNotifier(client)

	t.Run("关闭通知器", func(t *testing.T) {
		err := notifier.Close()
		assert.NoError(t, err)
	})
}

func TestRedisNotifier_WithChannel(t *testing.T) {
	ctx := context.Background()
	client, _ := setupTestRedis(t)
	notifier := NewNotifier(client, WithChannel("custom:channel"))

	t.Run("自定义频道发布事件", func(t *testing.T) {
		event := &distsaga.TransactionEvent{
			TxID:      "tx-custom",
			EventType: distsaga.EventTransactionCreated,
			State:     distsaga.StatePending,
		}
		err := notifier.Publish(ctx, event)
		require.NoError(t, err)
	})
}
