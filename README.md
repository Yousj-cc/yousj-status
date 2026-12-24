# Yousj Status — 全球故障预警

实时监测全球与国内主要服务是否故障，页面：https://yousj.cc/status/

## 四路信号（分开标注，任一路标红整卡标红并注明触发来源）
1. **本站自测**：后端每 90 秒探活全部服务（硬超时 6 秒）。单次失败只标黄，连续 3 次失败才标红；恢复需连续 2 次成功才转绿，防单点抖动误报。
2. **官方状态页**：Statuspage 等公开 JSON（Cloudflare、Discord、GitHub、OpenAI、Claude、Zoom、Reddit、DigitalOcean、Vercel、Epic、Atlassian、Docker、npm、PyPI、Coinbase、Shopify、Dropbox、Figma、Twilio、Oracle Cloud、腾讯云健康看板），以及 Google Workspace / Google Cloud / AWS / Apple / Slack / Steam 的公开状态源，每 3 分钟刷新。
3. **用户报告聚合**：outage.report 各服务页（每 5 分钟）。Downdetector 对服务器抓取返回 403 机器人墙，不硬闯，降级为卡片外链并在页面注明。
4. **本站用户反馈**：「我也打不开」按钮，30 分钟窗口内 3 人反馈标红、1–2 人标黄。按 IP+浏览器指纹哈希去重（只存哈希，不存隐私），接口限流。

## 查任意服务 / 网站
输入服务名或域名，当场检测 DNS、HTTP 状态码与响应时间、跳转链、TLS 证书有效期（连续两次失败才判打不开），并搜近期故障报告，给出「它挂了还是只有你打不开」的判断。只允许公开域名，拦截内网/保留地址与非 http(s) 跳转（防 SSRF），限流 + 10 分钟缓存，结果可分享 `/status/?q=域名`。

## 架构
- 后端 `server.py`（Python 标准库，零依赖）：后台线程按各自周期轮询上游并缓存落库（SQLite：探测历史、事件、反馈），前端与 API 只读缓存，用户刷新永不触发上游抓取。
- 历史从上线时刻开始积累：24 小时可用率、故障时长、事件时间线、延迟趋势线，不回填假数据。
- 前端 `index.html`：总览、分类筛选（含国内）、搜索、收藏置顶、声音提醒（默认关）、中英切换、服务详情页（`?s=id`）、30 秒局部刷新。
- 管理员（站长账号，服务端校验登录态）：卡片/详情可「网页下架」隐藏服务（持久化），已下架列表可恢复上架；普通访客看不到也调不了接口。

## 公开接口
- JSON：`https://yousj.cc/status/api.json`
- RSS：`https://yousj.cc/status/feed.xml`
- 徽章：`https://yousj.cc/status/badge/<service-id>.svg`
- 查任意域名：`https://yousj.cc/status/api/check?q=example.com`

## 部署
```bash
mkdir -p /opt/yousj-status
cp server.py index.html /opt/yousj-status/
cp yousj-status.service /etc/systemd/system/
systemctl enable --now yousj-status
# nginx: location ^~ /status/ { proxy_pass http://127.0.0.1:18744; ... }（见 nginx-status.conf）
```

作者：Yousj

## License

MIT + NO CLAUDE License (MITNC-1.0) — see [LICENSE](LICENSE). No Claude / Anthropic use permitted.
