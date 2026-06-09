/*
 * @Author: kamalyes 501893067@qq.com
 * @Date: 2026-05-25 10:22:08
 * @LastEditors: kamalyes 501893067@qq.com
 * @LastEditTime: 2026-06-09 12:21:56
 * @FilePath: \go-distsaga-redis-adapter\options.go
 * @Description: Redis 适配器配置选项
 *
 * Copyright (c) 2026 by kamalyes, All Rights Reserved.
 */
package redisadapter

import "github.com/kamalyes/go-logger"

// Option Redis 适配器配置选项函数
type Option func(*RedisAdapter)

// WithKeyPrefix 设置 Redis key 前缀
// 默认为 "distsaga:tx:"
func WithKeyPrefix(prefix string) Option {
	return func(a *RedisAdapter) {
		a.prefix = prefix
	}
}

// WithLogger 设置日志记录器
func WithLogger(l logger.ILogger) Option {
	return func(a *RedisAdapter) {
		a.logger = l
	}
}

// NotifierOption Redis 通知器配置选项函数
type NotifierOption func(*RedisNotifier)

// WithChannel 设置 Redis Pub/Sub 频道名称
// 默认为 "distsaga:events"
func WithChannel(channel string) NotifierOption {
	return func(n *RedisNotifier) {
		n.channel = channel
	}
}

// WithNotifierLogger 设置通知器日志记录器
func WithNotifierLogger(l logger.ILogger) NotifierOption {
	return func(n *RedisNotifier) {
		n.logger = l
	}
}
