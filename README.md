# TdxClient — 通达信 JSON-RPC 异步 Python 客户端

基于 `aiohttp` + `asyncio` 的通达信 TdxRpc 插件异步封装，覆盖 69 个 JSON-RPC 接口。

## 功能特性

- **纯异步** — `async with TdxClient() as c:` 模式，基于 `aiohttp.ClientSession`
- **连接池 + 并发控制** — 默认 10 路并发信号量，复用 TCP 连接
- **自动分块并发** — stock_list 超过 100 只自动分片，`asyncio.gather` 并发请求后合并结果。K 线按 `24000//count` 动态确定每块最大只数，规避服务端数据点上限
- **编码容错** — 响应优先 UTF-8，失败自动降级 GBK
- **覆盖全面** — 行情 / 基础信息 / 板块 CRUD / 财务专业数据 / 股本 IPO ETF / 刷新下载 / 交互 / 交易账户 / 公式系统，共 69 个公开方法
- **零外部依赖（除 aiohttp）** — 仅需 `pip install aiohttp`

## 环境要求

- Python ≥ 3.10（`int | None` 语法）
- 通达信客户端已启动，且 TdxRpc 插件正常运行
- 插件默认监听 `http://127.0.0.1:17709/`

## 安装

```bash
pip install aiohttp
```

## 快速开始

```python
import asyncio
from tdx_client import TdxClient

async def main():
  async with TdxClient() as c:
    # 查询服务是否可用
    print(await c.available())

    # 获取股票列表
    codes = await c.get_stock_list(list_type=50)
    print(f"共 {len(codes)} 只股票")

    # 获取行情快照
    snap = await c.get_snapshot("000001.SZ")
    print(snap)

    # 获取 K 线
    kline = await c.get_kline(["000001.SZ", "000002.SZ"], period="1d", count=10)
    print(kline)

asyncio.run(main())
```

## API 速览

### 辅助

| 方法 | 说明 |
|------|------|
| `available()` | 探测 TDX 服务是否可用（超时 3s） |

### 行情类

| 方法 | 说明 |
|------|------|
| `get_snapshot(stock_code)` | 实时快照（五档盘口、现价、涨跌幅等） |
| `get_kline(stock_list, period, count, ...)` | K 线数据，按 24000//count 动态分块 |
| `fetch_kline(code, **kwargs)` | 单只简化 K 线 `{timestamps, open, ...}` |
| `fetch_kline_batch(codes, **kwargs)` | 多只简化 K 线 `{code: {timestamps, ...}}` |
| `get_price_volume(stock_list)` | 批量最新价 + 成交量 |
| `get_more_info(stock_code)` | 60+ 字段实时行情（PE/PB/52周高/低等） |

### 基础信息

| 方法 | 说明 |
|------|------|
| `get_stock_info(stock_code)` | 股本、财务指标、行业分类 |
| `get_stock_list(list_type)` | A 股 / 沪深 300 / 科创板 / 北交所 等分类列表 |
| `get_trading_dates(market, ...)` | 交易日列表 |
| `get_trading_calendar(market, ...)` | 交易日历（含休市） |
| `get_relation(stock_code)` | 所属板块分类（行业/概念/风格/地区） |
| `get_divid_factors(stock_code)` | 除权除息数据 |
| `match_stock(keyword)` | 模糊搜索股票 |

### 板块管理

| 方法 | 说明 |
|------|------|
| `get_sector_list()` | 所有板块列表 |
| `get_user_sectors()` | 自定义板块列表 |
| `get_sector_stocks(block_code, block_type)` | 板块成份股 |
| `create_sector(code, name)` | 创建自定义板块 |
| `delete_sector(code)` | 删除 |
| `rename_sector(code, name)` | 重命名 |
| `clear_sector(code)` | 清空成份股 |
| `send_user_block(code, stocks)` | 追加股票到板块 |

### 财务 & 专业数据

| 方法 | 说明 |
|------|------|
| `get_financial_data(stock_list, field_list, ...)` | 专业财务数据（需下载） |
| `get_financial_data_latest(stock_list, field_list)` | 最新一期财务数据 |
| `get_financial_data_by_date(stock_list, field_list, year, mmdd)` | 按报告期获取 |
| `get_gpjy_value(stock_list, field_list, ...)` | 个股经营数据（股东户数等） |
| `get_gpjy_value_by_date(...)` | 按日期获取 |
| `get_bkjy_value(stock_list, field_list, ...)` | 板块经营数据（市盈率等） |
| `get_bkjy_value_by_date(...)` | 按日期获取 |
| `get_scjy_value(field_list, ...)` | 市场经营数据（总市值等） |
| `get_scjy_value_by_date(...)` | 按日期获取 |
| `get_gp_one_data(stock_list, field_list)` | 单一数值指标（净利润等） |

**常用字段代码：**

| 代码 | 含义 |
|------|------|
| FN001 | 基本每股收益 |
| FN002 | 净利润 |
| FN010 | 营业收入 |
| GP01 | 股东户数 |
| GP06 | 融资融券余额 |
| BK05 | 板块市盈率 |
| BK06 | 板块市净率 |
| SC01 | 沪深总市值 |
| SC02 | 沪深流通市值 |
| GO01 | 年度净利润 |

### 股本 / 可转债 / IPO / ETF

| 方法 | 说明 |
|------|------|
| `get_gb_info(stock_code, ...)` | 股本信息 |
| `get_gb_info_by_date(stock_code, ...)` | 每日股本变化 |
| `get_kzz_info(stock_code)` | 可转债行情 |
| `get_ipo_info()` | 新股申购信息 |
| `get_trackzs_etf_info(zs_code)` | 跟踪指数的 ETF 列表 |

### 刷新 / 下载

| 方法 | 说明 |
|------|------|
| `refresh_cache(market)` | 刷新行情缓存 |
| `refresh_kline(stock_list, period)` | 刷新 K 线缓存 |
| `download_file(stock_code, ...)` | 下载数据文件（十大股东等） |

### 交互

| 方法 | 说明 |
|------|------|
| `send_message(msg)` | 向通达信主程序发消息 |
| `send_file(path)` | 发送文件 |
| `send_warn(stock_list, ...)` | 发送预警/策略信号 |
| `send_bt_data(stock_code, ...)` | 发送回测 TQ 数据 |
| `exec_to_tdx(url)` | 在通达信内执行命令 |

### 交易账户（需先登录）

| 方法 | 说明 |
|------|------|
| `stock_account()` | 获取登录账户 ID |
| `query_stock_asset(account_id)` | 资金资产查询 |
| `query_stock_orders(account_id, ...)` | 当日委托查询 |
| `query_stock_positions(account_id)` | 持仓查询 |
| `order_stock(account_id, ...)` | 下单 |
| `cancel_order_stock(account_id, ...)` | 撤单 |

### 公式系统

| 方法 | 说明 |
|------|------|
| `formula_set_data(stock_code, ...)` | 设置公式 K 线数据 |
| `formula_set_data_info(stock_code, ...)` | 设置公式数据范围 |
| `formula_get_data()` | 获取公式计算后数据 |
| `tdx_formula(formula_type, formula_name, ...)` | 运行公式（0=指标 1=选股 2=交易） |
| `formula_zb(...)` | 运行指标公式（type=0 快捷） |
| `formula_xg(...)` | 运行选股公式（type=1 快捷） |
| `formula_exp(...)` | 运行交易系统公式（type=2 快捷） |
| `formula_process_mul(...)` | 多股票批量运行公式 |
| `formula_process_mul_xg(...)` | 多股票选股 |
| `formula_process_mul_zb(...)` | 多股票指标 |
| `formula_process_mul_exp(...)` | 多股票交易系统 |
| `formula_get_all(formula_type)` | 公式列表 |
| `formula_get_info(formula_type, code)` | 公式详细信息 |

## 配置

在 `tdx_client.py` 顶部调整类常量：

| 常量 | 默认值 | 说明 |
|------|--------|------|
| `_URL` | `http://127.0.0.1:17709/` | TDX 插件地址 |
| `_MAX_PER_REQUEST` | `100` | 单次请求最大股票数（服务端限制，价格类无限制用 500 更快） |
| `_MAX_KLINE_POINTS` | `24000` | K 线单请求数据点上界，`max_per=min(100, 24000//count)` |
| `_MIN_CHUNK_SIZE` | `100` | 超过此数才分块并发（收益 > 开销的临界点） |
| `_POOL_SIZE` | `10` | 连接池 / 并发上限 |
| `_TIMEOUT` | `30` | 请求超时秒数 |

**分块策略：** 当列表长度 > `_MIN_CHUNK_SIZE`(100) 时自动分块，
块大小 = `min(mpr, max(100, ceil(总数 / _POOL_SIZE)))`（`mpr` 默认 100，K 线按 24000//count 动态计算），
确保不触发服务端数据点上限。也支持 `max_per_request` 覆写（如 `get_price_volume` 用 500）。

## 完整示例

见 [`demo.py`](demo.py)，覆盖全部 69 个方法的调用签名、参数说明和返回结构示例。

## 许可证

MIT
