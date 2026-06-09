# go-distsaga-redis-adapter

基于 Redis 的 [go-distsaga](https://github.com/kamalyes/go-distsaga) 存储和通知适配器，实现 `FullStoreAdapter` + `TransactionNotifier` 接口

## 特性

- 实现 `FullStoreAdapter` 接口（StoreAdapter + FilteredStoreAdapter + ContextStoreAdapter）
- 实现 `TransactionNotifier` 接口（基于 Redis Pub/Sub）
- 使用 `SET NX` 保证保存操作的幂等性
- 支持 TTL 管理（`SetTTL` / `GetTTL`）
- 支持按状态计数（`CountByState`）
- 可自定义 key 前缀和 Pub/Sub 频道
- 集成 [go-logger](https://github.com/kamalyes/go-logger) 日志，关键操作均有日志输出

## 安装

```bash
go get github.com/kamalyes/go-distsaga-redis-adapter
```

## 快速开始

### 电商下单 SAGA 场景

以下示例模拟一个典型的电商下单流程：创建订单 → 扣减库存 → 扣减余额，使用 Redis 作为分布式事务的存储后端

```go
package main

import (
    "context"
    "fmt"
    "time"

    "github.com/kamalyes/go-distsaga"
    redisadapter "github.com/kamalyes/go-distsaga-redis-adapter"
    "github.com/kamalyes/go-logger"
    "github.com/redis/go-redis/v9"
)

func main() {
    // 1. 创建日志记录器
    log := logger.NewLogger().
        WithLevel(logger.INFO).
        WithPrefix("[ORDER-SERVICE] ").
        WithShowCaller(false).
        WithColorful(true).
        WithTimeFormat(time.DateTime)

    // 2. 创建 Redis 客户端
    rdb := redis.NewClient(&redis.Options{
        Addr: "localhost:6379",
    })

    // 3. 创建 Redis 适配器（注入日志）
    adapter := redisadapter.New(rdb,
        redisadapter.WithKeyPrefix("order:saga:"),
        redisadapter.WithLogger(log),
    )

    // 4. 创建 Redis 通知器（注入日志）
    notifier := redisadapter.NewNotifier(rdb,
        redisadapter.WithChannel("order:saga:events"),
        redisadapter.WithNotifierLogger(log),
    )

    ctx := context.Background()

    // 5. 创建电商下单 SAGA 事务
    tx := distsaga.NewTransaction("order-create", distsaga.ModeSaga)
    tx.Payload = map[string]interface{}{
        "orderId":    "ORD-20260609-001",
        "userId":     "USR-10086",
        "productId":  "SKU-8888",
        "quantity":   2,
        "totalAmount": 299.00,
    }

    // 6. 保存事务
    if err := adapter.SaveTransaction(ctx, tx); err != nil {
        log.Fatalf("保存事务失败: %v", err)
    }
    // 日志输出: [ORDER-SERVICE] [RedisAdapter] SaveTransaction: txID=xxx, name=order-create, mode=SAGA, state=Pending

    // 7. 启动 SAGA 流程 → Running
    if err := adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateRunning, map[string]interface{}{
        "currentStep": "deduct-stock",
    }); err != nil {
        log.Fatalf("更新状态失败: %v", err)
    }

    // 8. 发布事务事件（通知其他服务）
    _ = notifier.Publish(ctx, &distsaga.TransactionEvent{
        TxID:      tx.ID,
        TxName:    tx.Name,
        Mode:      distsaga.ModeSaga,
        EventType: distsaga.EventTransactionRunning,
        State:     distsaga.StateRunning,
    })

    // 9. 模拟业务执行：扣减库存成功 → 扣减余额成功 → 提交
    if err := adapter.UpdateTransactionState(ctx, tx.ID, distsaga.StateCommitted, map[string]interface{}{
        "stockDeducted":  true,
        "balanceDeducted": true,
        "currentStep":   "completed",
    }); err != nil {
        log.Fatalf("提交事务失败: %v", err)
    }

    // 10. 查询最终状态
    loaded, err := adapter.LoadTransaction(ctx, tx.ID)
    if err != nil {
        log.Fatalf("加载事务失败: %v", err)
    }
    fmt.Printf("订单 %s 最终状态: %s\n", loaded.Payload["orderId"], loaded.State)
}
```

### 通知器：跨服务事件订阅

在微服务架构中，库存服务和支付服务需要监听订单事务状态变化：

```go
package main

import (
    "context"
    "time"

    "github.com/kamalyes/go-distsaga"
    redisadapter "github.com/kamalyes/go-distsaga-redis-adapter"
    "github.com/kamalyes/go-logger"
    "github.com/redis/go-redis/v9"
)

func main() {
    log := logger.NewLogger().
        WithLevel(logger.INFO).
        WithPrefix("[STOCK-SERVICE] ").
        WithShowCaller(false).
        WithColorful(true).
        WithTimeFormat(time.DateTime)

    rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})

    notifier := redisadapter.NewNotifier(rdb,
        redisadapter.WithChannel("order:saga:events"),
        redisadapter.WithNotifierLogger(log),
    )

    // 库存服务订阅订单事件
    notifier.Subscribe(context.Background(), func(ctx context.Context, event *distsaga.TransactionEvent) error {
        switch event.EventType {
        case distsaga.EventTransactionRunning:
            log.Infof("收到订单执行事件: txID=%s, 执行扣减库存", event.TxID)
            // 执行库存扣减逻辑...
        case distsaga.EventTransactionCompensating:
            log.Warnf("收到订单补偿事件: txID=%s, 回滚库存", event.TxID)
            // 执行库存回滚逻辑...
        case distsaga.EventTransactionCommitted:
            log.Infof("收到订单提交事件: txID=%s, 确认库存扣减", event.TxID)
        }
        return nil
    })

    // 阻塞等待
    select {}
}
```

### 恢复挂起事务

使用 `LoadByState` 扫描需要恢复的事务：

```go
// 扫描所有处于 COMPENSATING 状态的事务（需要补偿恢复）
txs, err := adapter.LoadByState(ctx, distsaga.StateCompensating, 100)
if err != nil {
    log.Fatalf("扫描事务失败: %v", err)
}
for _, tx := range txs {
    log.Warnf("发现待补偿事务: txID=%s, name=%s", tx.ID, tx.Name)
    // 执行补偿恢复逻辑...
}

// 设置事务 TTL，自动清理已完成的事务
adapter.SetTTL(ctx, tx.ID, 24*time.Hour)
```

## 配置选项

### 存储适配器选项

| 选项 | 说明 | 默认值 |
|------|------|--------|
| `WithKeyPrefix(prefix)` | Redis key 前缀 | `distsaga:tx:` |
| `WithLogger(l)` | 日志记录器 | 空日志（不输出） |

### 通知器选项

| 选项 | 说明 | 默认值 |
|------|------|--------|
| `WithChannel(channel)` | Pub/Sub 频道名称 | `distsaga:events` |
| `WithNotifierLogger(l)` | 通知器日志记录器 | 空日志（不输出） |

## 日志输出示例

使用 `WithLogger` 注入日志后，关键操作会输出结构化日志：

```bash
2026-06-09 13:26:00 [ORDER-SERVICE] [RedisAdapter] SaveTransaction: txID=distsaga-xxx, name=order-create, mode=SAGA, state=Pending
2026-06-09 13:26:00 [ORDER-SERVICE] [RedisAdapter] UpdateTransactionState: txID=distsaga-xxx, state=Running, updates=map[currentStep:deduct-stock]
2026-06-09 13:26:01 [ORDER-SERVICE] [RedisAdapter] UpdateTransactionState: txID=distsaga-xxx, state=Committed, updates=map[stockDeducted:true balanceDeducted:true currentStep:completed]
2026-06-09 13:26:01 [ORDER-SERVICE] [RedisNotifier] Publish: txID=distsaga-xxx, eventType=TransactionRunning, state=Running, channel=order:saga:events
2026-06-09 13:26:01 [STOCK-SERVICE] [RedisNotifier] Subscribe: received event txID=distsaga-xxx, eventType=TransactionRunning, state=Running
```

## 扩展方法

Redis 适配器提供以下扩展方法（不在 `FullStoreAdapter` 接口中）：

| 方法 | 说明 |
|------|------|
| `SetTTL(ctx, txID, ttl)` | 为事务设置过期时间 |
| `GetTTL(ctx, txID)` | 获取事务剩余过期时间 |
| `CountByState(ctx, state)` | 统计指定状态的事务数量 |

## 存储格式

事务数据以 JSON 格式存储在 Redis 中：

```
Key:   distsaga:tx:{transactionID}
Value: {"id":"distsaga-xxx","name":"order-create","mode":0,"state":0,...}
```

## 运行测试

```bash
go test ./... -v
```

测试使用 [miniredis](https://github.com/alicebob/miniredis) 模拟 Redis 服务器，无需安装 Redis

## 依赖

- [go-distsaga](https://github.com/kamalyes/go-distsaga) - 分布式事务框架
- [go-logger](https://github.com/kamalyes/go-logger) - 日志记录器
- [go-redis/v9](https://github.com/redis/go-redis) - Redis 客户端

## License

MIT
