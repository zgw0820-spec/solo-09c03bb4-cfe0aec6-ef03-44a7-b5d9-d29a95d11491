# 演播室打板诊断（RTP / RTCP）

判断音画偏差发生在**发出时**还是**传输途中**：一轮测量同时打板音频与视频，
诊断端从两路 RTP marker 包与 RTCP Sender Report（SR）反推算术，给出

| 指标 | 含义 |
| --- | --- |
| 发送时差 `send_diff` | 音频相对视频的**真实发出**时刻差（来自两路各自的 RTP 时间轴 + 同一 NTP 时基） |
| 到达时差 `arrival_diff` | 两路 marker 包到达诊断端 monotonic 时钟的时刻差 |
| `offset` | `arrival_diff − send_diff`，即**传输途中**引入的偏差 |

`offset` 接近 0 → 偏差源自发送端；`offset` 与 `arrival_diff` 同向显著 →
偏差主要出在链路上。

## 运行

需要 Docker Compose：

```bash
docker compose up --build
```

- 诊断页：<http://localhost:8200/>
- 样例媒体端：<http://localhost:8100/>

诊断端监听 `5004/5005`（音频 RTP/RTCP）与 `5006/5007`（视频 RTP/RTCP），
样例端向 `diag:5004-5007` 发包。`docker-compose.yml` 已各自独立配置两路的
发出时差、RTP 链路延迟与 SR 延迟。

## 测量流程

1. 页面上「发起打板测量」，可设等待时限（默认 1100 ms），诊断端同时请求样例端发一组 marker 包。
2. 诊断端按端口分派 RTP / RTCP；**只有 marker=1 的 RTP 包**进入测量。
3. 每路轨道用**夹住 marker RTP 时间戳**的两份 SR 做 RTP→NTP 线性插值，
   得到 marker 的真实发送时刻。音频 48 kHz、视频 90 kHz，两路 SR 共用 NTP 时基，
   因此发送时差可直接相减。
4. 32 位时间戳回绕用模差 `(a - b) & 0xFFFFFFFF` 处理，跨回绕照算（见
   `tests/test_measurement.py::test_interpolated_across_32bit_wrap`）。
5. 时限内缺报告会在收到后**自动补算**；只有一份报告（或两份都在 marker 同侧）时
   按标称时钟外推，标为**暂估**。
6. 到点仍缺报告/标记 → 轨道名列出，整体状态**测量未定**，三项指标显示 `—`。

### 周期 SR 按轮发报 / 停报

样例端的 SR **不再常驻发送**，空闲时不发报：

1. 诊断端发起测量时，`POST /api/trigger` 携带本轮 `round_id` 与 `wait_timeout_ms`，
   样例端从收到打板请求起为该轮启动两路周期 SR（周期仍按 `sr_period_ms`）。
2. 手动「立即结算本轮」或超时自动结算时，诊断端 `POST /api/stop-sr` 通知停报；
   通知是 **fire-and-forget**，结算结果不等待样例端响应。
3. 样例端按 `round_id` 匹配停报：匹配则停止本轮周期 SR（已发出的报文仍可迟到到达）；
   **旧轮迟到的停报直接忽略**，不会中断新轮。
4. 停报请求丢失时，周期发报从收到打板请求起**最多持续本轮 `wait_timeout_ms`**，
   随后自行停止。
5. 页面勾选「模拟停报请求丢失」可跳过结算时的停报通知，观察样例端走到上限自停；
   打板页与样例页都显示两路**周期 SR 实发计数**与停止原因
   （收到停报 / 到达上限自停 / 被新一轮取代）。

### 切源

切换音频编码器时可选同时更换 SSRC，并可用「切源同时换 SSRC」。

- 切源重测会新建一轮，把**本轮以及历史出现过的音频 SSRC** 放进排除表；
  同轮锁定的音频 SSRC 之外的所有包/报告一律拒收，计数显示在页面。
- 样例端默认保留旧 SSRC 两轮打板的迟到包与 SR，用于验证排除确实生效。

## 时间模型（样例端）

`send_skew_ms` 真正推迟报文**离场**：RTP 时间戳与 SR 的 NTP 都在离场时刻生成，
所以它体现在 `send_diff`。`link_delay_ms` / `rtcp_delay_ms` 只推迟到达，
不改变 SR 里的 NTP，因此体现在 `offset`。默认演示值：
音频比视频早 60 ms 发出（`send_diff ≈ −60 ms`），视频链路比音频晚 40 ms
（`arrival_diff ≈ −100 ms`，`offset ≈ −40 ms`）。

## 接口

诊断端：`GET /api/state`、`POST /api/rounds`（`wait_timeout_ms` / `trigger_sample` /
`exclude_audio_ssrcs` / `drop_stop_request`）、`POST /api/rounds/current/finalize`、
`POST /api/codec`、`GET /api/sample`、`GET /api/health`。

样例端：`GET /api/state`、`POST /api/trigger`（`round_id` / `wait_timeout_ms`，均可选）、
`POST /api/stop-sr`（`round_id`，按轮匹配才停）、
`POST /api/tracks/{audio|video}/delays`（`send_skew_ms` / `link_delay_ms` /
`rtcp_delay_ms` / `sr_period_ms`）、`POST /api/switch-codec`。

## 测试

```bash
python3 -m pytest tests -q          # 协议解析、回绕换算、暂估、SSRC 排除、按轮 SR 与停报通知
bash scripts/smoke.sh               # 本机起两端跑一轮，打印三项指标与样例端 SR 实发计数
```

无 Docker 时可用等价方式本机试跑：

```bash
DIAG_HOST=127.0.0.1 python3 -m uvicorn diag.sample_app:build_app --factory --host 127.0.0.1 --port 8100 &
SAMPLE_URL=http://127.0.0.1:8100 python3 -m uvicorn diag.app:build_app --factory --host 127.0.0.1 --port 8200 &
```

## 已知限制

- 本环境无 Docker，Compose 仅做了 YAML 结构校验，未实际 `docker compose up`；
  等价的本机双进程路径已实测（见下）。
- 停报通知是 fire-and-forget：样例端不可达时只在页面上标注发送失败，
  周期 SR 仍由本轮等待上限兜底停止。
- 周期 SR 实发计数按"调度离场"统计（不含打板前补发的一次性 SR）；
  带 `send_skew_ms` 的报文在停报后仍可能离场并迟到到达。
- 到达时刻依赖诊断端单机 `monotonic` 时钟，只比较两路相对差，未做跨机时钟同步。
- 暂估按标称时钟率外推，若发送端时钟本身漂移，暂估误差会随时间累积；夹逼到报告后自动改为实测。
- SSRC 排除表按“历史音频 SSRC”累积，长时间运行会缓慢增长；当前未设上限清理。
- 未实现 RTCP 复合包里的 RR/SDES 解析（只取 SR），也不校验 SR 的 NTP 单调性。

## 实测记录（2026-12-05，本机双进程）

| 场景 | send_diff | arrival_diff | offset | 状态 |
| --- | --- | --- | --- | --- |
| 默认演示（音频早 60ms，视频链路晚 40ms） | −60.7 ms | −101.0 ms | −40.4 ms | measured（两路夹逼） |
| 仅链路差（音频链路 +80ms，发出时差 0） | −0.0 ms | +79.7 ms | +79.8 ms | measured |
| SR 同侧单报告 | — | — | — | provisional（标称外推） |
| 音频无报告 | — | — | — | undetermined（缺项：音频） |
| 切 AAC + 换 SSRC，旧源迟到 | −60.7 ms | — | −38.7 ms | measured，旧 SSRC 10 个包/报告被拒 |

补算验证：SR 周期 800ms 时，触发后 0.5s 两路均为暂估（nominal），
1.3s 收到第二份报告后自动补算为夹逼实测（interpolated）。

按轮 SR / 停报验证（SR 周期 200ms）：

| 场景 | 结果 |
| --- | --- |
| 空闲 | 样例端不发 SR，`sr_round` 为空 |
| 超时结算（等待 1200ms） | 结算即通知停报，样例端实发 6/6 后停止，原因 `stop_request` |
| 手动结算（等待 5000ms，0.6s 时结算） | 样例端实发 4/4 即停，原因 `stop_request` |
| 模拟停报丢失（等待 2000ms，0.5s 时手动结算） | 结算后样例端继续发报，到 2000ms 上限自停，实发 10/10，原因 `timeout_cap` |
| 旧轮迟到停报 | 返回"轮次不匹配"，新轮继续发报不受影响 |
| 已发报文 | 停报后带 150ms 链路延迟的在途 SR 仍全部到达，之后无新报文 |

