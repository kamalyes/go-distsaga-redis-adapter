/*
 * @Author: kamalyes 501893067@qq.com
 * @Date: 2026-05-25 10:22:08
 * @LastEditors: kamalyes 501893067@qq.com
 * @LastEditTime: 2026-06-09 12:21:56
 * @FilePath: \go-distsaga-redis-adapter\notifier.go
 * @Description: 基于 Redis Pub/Sub 的事务通知器，实现 TransactionNotifier 接口
 *
 * Copyright (c) 2026 by kamalyes, All Rights Reserved.
 */
package redisadapter

import (
	"context"
	"encoding/json"
	"sync"

	"github.com/kamalyes/go-distsaga"
	"github.com/kamalyes/go-logger"
	"github.com/redis/go-redis/v9"
)

// 编译时检查 RedisNotifier 实现了 distsaga.TransactionNotifier 接口
var _ distsaga.TransactionNotifier = (*RedisNotifier)(nil)

// RedisNotifier 基于 Redis Pub/Sub 的事务通知器
// 使用 Redis 的 Publish/Subscribe 机制实现跨服务事件通知
type RedisNotifier struct {
	client  *redis.Client
	channel string
	logger  logger.ILogger
	mu      sync.Mutex
	subs    []*redis.PubSub
	cancel  context.CancelFunc
}

// NewNotifier 创建 Redis 通知器
// client: go-redis 客户端实例
// opts: 可选配置
func NewNotifier(client *redis.Client, opts ...NotifierOption) *RedisNotifier {
	n := &RedisNotifier{
		client:  client,
		channel: defaultChannel,
		logger:  logger.NewEmptyLogger(),
	}
	for _, opt := range opts {
		opt(n)
	}
	return n
}

// Publish 发布事务事件到 Redis 频道
func (n *RedisNotifier) Publish(ctx context.Context, event *distsaga.TransactionEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		n.logger.Errorf("[RedisNotifier] Publish.Marshal failed: txID=%s, eventType=%s, err=%v", event.TxID, event.EventType, err)
		return distsaga.WrapAdapterError("Notifier.Publish.Marshal", err)
	}
	if err := n.client.Publish(ctx, n.channel, data).Err(); err != nil {
		n.logger.Errorf("[RedisNotifier] Publish failed: txID=%s, channel=%s, err=%v", event.TxID, n.channel, err)
		return distsaga.WrapAdapterError("Notifier.Publish", err)
	}
	n.logger.Infof("[RedisNotifier] Publish: txID=%s, eventType=%s, state=%s, channel=%s", event.TxID, event.EventType, event.State, n.channel)
	return nil
}

// Subscribe 订阅 Redis 频道的事务事件
// 每次调用创建一个新的订阅连接
func (n *RedisNotifier) Subscribe(ctx context.Context, handler distsaga.TransactionEventHandler) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	sub := n.client.Subscribe(ctx, n.channel)
	n.subs = append(n.subs, sub)

	// 创建可取消的上下文
	subCtx, cancel := context.WithCancel(ctx)
	n.cancel = cancel

	n.logger.Infof("[RedisNotifier] Subscribe: channel=%s, starting event loop", n.channel)

	go func() {
		ch := sub.Channel()
		for {
			select {
			case <-subCtx.Done():
				n.logger.Infof("[RedisNotifier] Subscribe: context done, exiting event loop")
				return
			case msg, ok := <-ch:
				if !ok {
					n.logger.Warnf("[RedisNotifier] Subscribe: channel closed, exiting event loop")
					return
				}
				var event distsaga.TransactionEvent
				if err := json.Unmarshal([]byte(msg.Payload), &event); err != nil {
					n.logger.Warnf("[RedisNotifier] Subscribe.Unmarshal skipped: err=%v", err)
					continue
				}
				n.logger.Infof("[RedisNotifier] Subscribe: received event txID=%s, eventType=%s, state=%s", event.TxID, event.EventType, event.State)
				_ = handler(subCtx, &event)
			}
		}
	}()

	return nil
}

// Unsubscribe 取消所有订阅
func (n *RedisNotifier) Unsubscribe() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.cancel != nil {
		n.cancel()
		n.cancel = nil
	}

	for _, sub := range n.subs {
		if err := sub.Unsubscribe(context.Background()); err != nil {
			n.logger.Errorf("[RedisNotifier] Unsubscribe failed: channel=%s, err=%v", n.channel, err)
			return distsaga.WrapAdapterError("Notifier.Unsubscribe", err)
		}
	}
	n.subs = nil
	n.logger.Infof("[RedisNotifier] Unsubscribe: channel=%s, all subscriptions closed", n.channel)
	return nil
}

// Close 关闭通知器，释放所有订阅连接
func (n *RedisNotifier) Close() error {
	n.logger.Infof("[RedisNotifier] Close: shutting down notifier")
	if err := n.Unsubscribe(); err != nil {
		return err
	}
	return nil
}
