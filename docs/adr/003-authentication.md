# ADR-003：本地演示认证

## 决策

Core 使用短期 JWT Access Token 和可撤销、只存哈希的 Refresh Token。WebSocket 在握手查询参数中携带短期 Access Token，并强制校验房间成员关系。

## 原因

浏览器 WebSocket API 不能自由设置 Authorization Header。查询参数可能进入代理日志，因此只能使用短期 Token，生产环境必须使用 TLS、日志脱敏，并可进一步换成一次性 WebSocket Ticket。

