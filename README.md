# Go 实时聊天室（WebSocket）

基于 Go 标准库 `net/http` + `gorilla/websocket` 的多人实时聊天室，附带一个浏览器端页面。
**这是一个学习项目**：核心服务端结构参考了 Nic Raboy 的公开教程，在此基础之上完成了源码逐行研读与注释、前端页面、云端部署与排障实践。

## 功能

- 多人在线，消息实时广播（WebSocket 长连接）
- 用户上下线系统通知
- 浏览器端聊天页面（`index.html`），断线自动重连
- 单进程内存态实现，无数据库依赖

## 技术栈

- Go（`net/http`、goroutine、channel、`select`）
- `github.com/gorilla/websocket`、`github.com/satori/go.uuid`
- 前端：原生 HTML / CSS / JavaScript（无框架）

## 运行

```bash
go run .
```

然后浏览器打开 <http://localhost:12345>，多开几个标签页即可互相发消息。

编译为单个可执行文件：

```bash
go build -o chat .
./chat
```

## 架构要点

服务端用一个 `ClientManager` 集中管理所有连接，通过三个 channel 与主循环通信：

| channel | 作用 |
| --- | --- |
| `register` | 新连接注册 |
| `unregister` | 断线注销 |
| `broadcast` | 消息广播 |

所有对 `clients` map 的读写都发生在 `manager.start()` 这个**单 goroutine** 的 `for-select` 循环里，因此天然避免了 map 的并发读写冲突——不需要加锁。每个客户端各有一个 `read()` 和一个 `write()` goroutine，两者通过 `send` channel 传递消息，写操作被收敛到 `write()` 一处。

`main.go` 中的中文注释是我阅读 Go 运行时 channel 实现（`sudog`、`sendq` / `recvq`、goroutine 调度）时的学习笔记。

## 部署

- 编译静态二进制，`systemd` 托管实现开机自启与异常拉起
- `Nginx` 反向代理，需为 WebSocket 配置 `Upgrade` / `Connection` 头
- 云服务器安全组与防火墙放行端口

## 已知限制

- 消息不做持久化，重启即丢
- 未实现房间与私聊（`Message` 结构体中的 `Recipient` 字段已预留但未使用）
- `CheckOrigin` 目前允许所有来源，生产环境应收紧为具体域名
- 无鉴权，任何人拿到地址即可加入

## 致谢

- [Nic Raboy — Real-time chat with Go and WebSocket](https://www.nicraboy.com/post/2017/06/17/go-websocket-tutorial)
- [gorilla/websocket](https://github.com/gorilla/websocket)
