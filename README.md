# 大页连续内存整理 + 压缩池演练（Flask + SQLite）

一个可交互的内存整理/页缓存回源/压缩池演练台：用 SQLite 表模拟 16 个 4 KiB 内存槽和后备盘，
演示连续 4 槽目标区、干净页释放、脏页搬迁/写回、整理暂停期间虚拟机读写、缺页重缓存、
直读直写、写回失败后的整批事务回滚、四槽腾齐后立即分配给新虚拟机，以及**后备盘写回吃紧时的
压缩池换出、池页读写、改写三策略和下调字节上限的缩池事务**。

## 启动

### Docker Compose

```bash
docker compose up --build
# 打开 http://localhost:8000
```

数据保存在 Compose 命名卷 `memory-drill-data` 中，数据库文件为容器内 `/data/sim.db`。
宿主机端口可用 `PORT=18000 docker compose up --build` 覆盖。

### 本地 Python

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python app.py
# 默认 http://127.0.0.1:8000；也可：
DB_PATH=/tmp/memory-drill.db PORT=8000 python app.py
```

运行自动化测试：

```bash
python -m unittest discover -s tests -v
```

测试只依赖标准库即可运行核心测试；安装 Flask 后会额外运行 HTTP/模板测试。

## 初始样例

| 槽 | 归属 | 磁盘页 | 状态 |
|---:|---|---:|---|
| 0 | 原 VM 缓存 | P00 | 脏 |
| 1 | 原 VM 缓存 | P01 | 干净 |
| 2 | 原 VM 缓存 | P02 | 脏 |
| 3 | 空 | — | 目标区内空槽 |
| 4–14 | 原 VM 干净缓存 | P03–P13 | 干净 |
| 15 | 空 | — | 默认目标 0–3 的区外唯一空槽 |

后备盘初始化 P00–P31；P14 起没有缓存槽，可用于演示缺页。

目标首槽只能是 `0/4/8/12`，即编号必须为 4 的倍数。

## 推荐演练：暂停期改写 + 第二次写回失败

1. 点击“重置样例”。
2. 选择目标 `0 — 3 槽`，搬页限额 `1`，写回限额 `2`，勾选“模拟第 `2` 次写回失败”，
   然后点击“选定本批动作并暂停整理”。
   - 选定时只有两个脏页，因此初定方案是搬 1、写回 1、释放干净页 1。
3. 在“原虚拟机按磁盘页号读写”中：
   - 向 P01 写入 `PAUSE-DIRTY-P1`：干净页在暂停期间变脏；
   - 向 P00 写入 `PAUSE-LATEST-P0`：更新待搬页的最新内容。
4. 点击“继续：重算并执行本批”。
   - 继续时会重新规划为：P00 搬到槽 15，P01、P02 写回；
   - 第 2 次写回（P02）触发模拟错误；
   - 整个批次在一个 SQLite `BEGIN IMMEDIATE` 事务中回滚：
     槽 0/1/2 仍是原 VM 页，槽 15 仍空，事务内的第一次写回也撤销；
   - 但暂停期间已经独立提交的 P00/P01 改写仍保留。
5. 点击“清除故障后继续”。
   - 系统再次按当前三个脏页和一个区外空槽规划；
   - 实际搬页 1、写回 2、干净释放 0；
   - 槽 0–3 立即变为 `new-vm / hugepage`，原 VM 的 `page_id` 映射被清空。
6. 再让原 VM 读 P01：
   - P01 的缓存槽已分配给新 VM，槽 15 又被 P00 占用，因此结果是 `direct_disk`；
   - 读 P00 会在槽 15 命中，并看到暂停期间写入的最新内容。

缺页路径可单独验证：重置并创建目标 0 的批次后，读 P14 会重缓存到区外槽 15；
再读/写 P15 时区外已无空槽，会直接读/写后备盘且不占用受保护的目标槽。

## 压缩池（后备盘写回吃紧时）

值班员可在网页（或 JSON API）设定压缩池的**压缩字节上限**，并按磁盘页号把原虚拟机的
驻留页换出。池页保存在独立的 `pool_pages` 表中，是正文的无损 zlib 压缩副本。

### 换出与计费

- 换出按页号进行，支持一次提交多页，整批“全或无”：先在内存里逐页压缩并做
  **解压往返校验**，全部能在当前上限内容纳后，才把压缩副本写入 `pool_pages`，
  随后才释放原驻留槽。任一页放不下则整批失败，正文和占用照旧，不释放任何槽。
- 占用按**压缩后的字节数**累计（`compressed_len`），不是原始 4 KiB。
- 池页不访问后备盘：来宾仍按原页号读写，命中池页时现场解压返回；后备盘内容和
  `write_count` 都不因换出/池读而改变。
- 其他缺页路径不变：先在整理区外空槽重建缓存，没有空槽就直读/直写后备盘，
  目标区槽始终受保护。

### 改写池页的三种安置（任一可行就写成）

来宾改写一个池页时，按顺序尝试，第一种可行即成功，并在同一 `BEGIN IMMEDIATE`
事务内完成：

1. **留池**：新正文重新压缩后仍不超过当前上限（`已用 − 旧压缩长 + 新压缩长 ≤ cap`）。
2. **迁入整理区外空槽**：池里放不下但区外有空槽时，从池中删除该页，把新正文（置脏）
   写入该区外空槽。
3. **与区外原 VM 驻留页交换**：区外无空槽时，找一个区外驻留页作为“受害者”，把新正文
   写进受害者的槽，再把受害者正文压缩入池；换入的受害者同样按压缩字节计费，且换后
   总占用仍须在上限内。

三种方式都不可行（新正文超限、区外无空槽、且任何受害者换入都会超上限）时返回 409
`PoolOverflow`，池正文和占用保持不变。

### 下调上限（缩池）的暂停—重选—提交

下调上限且当前占用已超过新上限时，系统创建一个**缩池批次**并暂停提交：

- 准备阶段按“压缩体积最大优先”选出一批池页，解压到 `pool_shrink_items` 暂存，
  映射到当前整理区外的空槽；解压在短事务里完成，**不阻塞来宾读写**。
- 暂停期间旧上限仍然有效。来宾可以照常读写：改写待迁页（池内更新为最新正文）或
  通过缺页占用原定空槽。
- 继续提交时**不沿用旧快照**，而是重新读取最新的池、槽位和活动整理区整体重选：
  重新规划选页与目标槽、重新解压最新正文，然后在一个 `BEGIN IMMEDIATE` 事务里
  整批迁移并下调上限。**新上限和整批页位一起生效**，不存在半迁移。
- 若重选后仍无处安置（区外空槽不足），提交失败并把该缩池标记为 `rejected`，
  沿用旧上限，池页和占用不变。
- **提交前重启**：进程首次打开数据库（`init_db`）时会把所有未到终态的缩池标记为
  `void_restart`、清空暂存表，沿用旧上限；而来宾在独立事务里已提交的改写全部保留。
- 也可以主动作废（cancel）一个暂停中的缩池。

上调或维持上限、以及当前占用本就不高于新上限时，立即生效，不需要迁移。

### 压缩池相关表

- `pool_pages`：`page_id`、zlib `compressed`（BLOB）、`compressed_len`、`raw_len`、
  `dirty`、`origin_slot`。
- `pool_shrinks`：每次缩池的旧/新上限、状态（`paused/applied/rejected/void_restart`）、
  准备方案与结果 JSON。
- `pool_shrink_items`：暂停期解压暂存的待迁正文与目标槽。
- 上限本身存在 `kv` 表的 `pool_cap` 键，默认 `4096` 字节。

## HTTP/JSON API

```bash
curl -s http://127.0.0.1:8000/api/state | jq

curl -s -X POST http://127.0.0.1:8000/api/batches \
  -H 'Content-Type: application/json' \
  -d '{"target_start":0,"move_quota":1,"writeback_quota":2,"fail_on_writeback_index":2}'

curl -s -X POST http://127.0.0.1:8000/api/guest/write \
  -H 'Content-Type: application/json' \
  -d '{"page_id":1,"content":"pause edit"}'

curl -s -X POST http://127.0.0.1:8000/api/batches/1/resume \
  -H 'Content-Type: application/json' -d '{}'

curl -s -X POST http://127.0.0.1:8000/api/batches/1/resume \
  -H 'Content-Type: application/json' -d '{"clear_fault":true}'

curl -s -X POST http://127.0.0.1:8000/api/guest/read \
  -H 'Content-Type: application/json' -d '{"page_id":14}'

# 压缩池：换出（page_ids 可多页，整批全或无）
curl -s -X POST http://127.0.0.1:8000/api/pool/swap-out \
  -H 'Content-Type: application/json' -d '{"page_ids":[0,2]}'

# 设定压缩字节上限；下调且超限时返回 paused 缩池批次
curl -s -X POST http://127.0.0.1:8000/api/pool/cap \
  -H 'Content-Type: application/json' -d '{"cap":100}'

# 继续提交 / 作废缩池
curl -s -X POST http://127.0.0.1:8000/api/pool/shrinks/1/resume \
  -H 'Content-Type: application/json' -d '{}'
curl -s -X POST http://127.0.0.1:8000/api/pool/shrinks/1/cancel

curl -s -X POST http://127.0.0.1:8000/api/reset
```

HTML 表单路由为 `/ui/batches`、`/ui/batch/resume`、`/ui/batch/fault`、
`/ui/guest`、`/ui/cancel`、`/ui/reset`，以及压缩池的
`/ui/pool/swap-out`、`/ui/pool/cap`、`/ui/pool/shrink/resume`、
`/ui/pool/shrink/cancel`。

## 实现说明

### SQLite 表

- `slots`：16 个槽，字段包括 `owner`（`old-vm` / `new-vm` / `NULL`）、
  `role`、`page_id`、`dirty`、`content`。
- `disk_pages`：后备盘页号、内容、写盘次数。
- `batches`：每批的目标、限额、故障序号、状态、初定方案、继续时执行方案和实际结果。
- `events`：页面事件日志。
- `kv`：当前批次、活动目标区、最近一次新 VM 分配，以及压缩池字节上限 `pool_cap`。
- `pool_pages` / `pool_shrinks` / `pool_shrink_items`：压缩池页、缩池批次与暂停暂存。
- 部分唯一索引保证同一个磁盘页在原 VM 下最多只有一个缓存槽。

### 限额内最大化腾槽

设目标区内：

- `F` 为原本已空槽数；
- `C` 为干净页数，均可直接释放，不占用搬页/写回限额；
- `D` 为脏页数；
- `E` 为目标区外当前空槽数；
- `M/W` 为搬页/写回限额。

系统先按槽号选择最多 `min(M,E,D)` 个脏页搬到区外空槽，再对剩余脏页写回最多
`min(W,D-moves)` 个。腾出的槽数为：

```text
F + C + moves + writebacks
```

因此在给定限额和区外空槽数下达到最大可释放数。当前平局策略是“能搬则先搬”，
随后写回；执行时不使用旧方案快照，而是重新读取已提交的脏位、内容和空槽。

### 暂停、读写与事务边界

- “选定本批动作并暂停”只生成并保存初定方案，不执行整理。
- 暂停期间的 VM 读/写是独立 SQLite 语句/事务，写入成功后立即落库。
- 继续时调用 `compute_plan()` 重算；搬移和写回都读取槽内当前最新文本。
- 真正执行批次时开启 `BEGIN IMMEDIATE`：干净释放、搬迁、盘页更新、源槽清理、
  四槽后的新 VM 分配和批次结果在同一事务中。
- 若指定序号的写回触发 `WritebackSimulated`，执行 `ROLLBACK`。
  因此本批中已经做过的释放、搬迁和第一次写回全部撤销；
  暂停期间在另一个事务中成功提交的 VM 改写不会回滚。
- 回滚后批次状态为 `rolled_back`，可保留故障重试以复现，或清除故障后继续。

### VM 地址翻译

按磁盘页号查找 `owner='old-vm'` 的槽：

1. 命中：读/写当前槽；写入置脏。
2. 未命中且目标区外有空槽：读取后备盘并在区外槽重建干净缓存；写缺页则建脏缓存。
3. 未命中且无区外空槽：读直接返回盘内容，写直接 upsert 后备盘。
4. 四槽腾齐后，同事务把四槽改成 `owner='new-vm', role='hugepage'` 并清空 `page_id`。
   原 VM 按页号不可能再命中这些槽，之后只能搬迁命中、区外重缓存或直读直写盘。

## 实测记录

在本机用临时依赖目录（`get-pip.py` 引导，`--target /tmp/pydeps`）安装
Flask 3.1.3、gunicorn 23.0.0、PyYAML 后执行：

```text
Ran 30 tests in 2.5s

OK
```

其中标准库可跑的核心测试 24 个，安装 Flask 后追加 6 个 HTTP/模板测试。压缩池覆盖：

- 换出后压缩副本入池、原槽在存妥后才释放、按压缩字节计费、盘 `write_count` 不变；
- 整批换出超限时全或无回滚，正文和占用照旧；非驻留页/重复换入被拒绝；
- 池页读取走 `pool_hit` 现场解压、不访问后备盘；其他缺页仍走区外空槽或直读直写；
- 改写三策略：留池、迁入区外空槽、与区外驻留页交换（含换入正文按压缩字节计费）；
- 三种安置都不可行时返回 `PoolOverflow` 且池正文/占用不变；
- 缩池暂停后提交整批生效；暂停期来宾改写待迁页、占用原定空槽，提交时按最新状态重选；
- 无处安置时缩池失败作废、沿用旧上限、无半迁移；
- 提交前重启把缩池置 `void_restart`、清暂存、沿用旧上限，而已提交的来宾改写保留；
- Flask 首页渲染、换出/缩池 JSON API、HTTP 409 溢出与作废响应、UI 表单重定向。

还实际启动 `python app.py`（临时 `DB_PATH`）并用 `curl`/HTTP 脚本试跑：

```text
换出 P0,P2：swapped_out，used 0 -> 158（各 79 压缩字节），槽 0/2 变空，盘 write_count=0
池读 P0：mode=pool_hit, slot_no=null, compressed_len=79，后备盘内容不变
策略1 留池：pool_rewrite_in_pool，used 158 -> 101
策略2 迁空槽：cap=200 下 400 字节低冗余正文（压缩后 345）-> pool_rewrite_to_free_slot, slot=15
策略3 交换：区外无空槽 -> pool_rewrite_swap, slot=0, victim=P0, used 192 -> 175
缩池：换出 P0/P1/P2（used=254）后下调 cap=79，shrink 暂停、旧 cap=65536 仍有效；
      来宾争槽缺页 + 改写待迁页后继续：applied, used 188 -> 30, cap=79，整批页位一起生效
无处安置：目标区保护了计划槽位、区外仅剩 1 空槽时提交返回 HTTP 409，shrink=rejected，cap 不变
重启：进程重开后 shrink=void_restart，cap 沿用 65536，池页仍在、槽 0/2 仍空，
      来宾改写 GUEST-KEPT-ACROSS-RESTART 保留；继续已作废缩池返回 HTTP 409
UI：/ui/pool/swap-out、/ui/pool/cap、/ui/pool/shrink/resume 均 302 跳转，
    暂停面板“待提交缩池 / 暂停提交中 / 继续提交 / 作废”正常渲染
```

并用与容器相同的命令启动 gunicorn（`--preload --workers 2 --threads 4`）验证：
双 worker 下 `/healthz`、池状态查询、换出与池读均正常，WAL 模式下跨 worker 数据一致。

`compose.yaml` 已用 PyYAML 解析校验，`Dockerfile` 的基础镜像、gunicorn 启动命令、
`EXPOSE`、`HEALTHCHECK`、`VOLUME` 均逐项核对；当前执行环境没有 `docker`/`docker compose`
可执行程序和守护进程，因此没有在这里实际执行 `docker compose up --build`。

## 已知简化和缺项

- 这是状态/事务演练，不是 Linux 内核、KVM 或真实 2 MiB 大页分配；没有真实 mmap、
  DMA、页表项或进程地址空间。
- “4 KiB 页”用短文本内容和 4096 字节写入上限模拟，没有把每页填充到完整 4096 字节；
  压缩池用 zlib 真实无损压缩，但“压缩字节”是文本 UTF-8 编码后的长度，而非硬件压缩器计数。
- “暂停整理/缩池”是批次执行前的持久状态；批次内部仍由一个同步 SQLite 事务原子完成，
  没有模拟每条搬页/写回/解压操作之间的任意并发交错（解压放在独立短事务以避免长阻塞）。
- 写回失败是指定序号的应用层注入；没有模拟真实磁盘部分写、掉电、坏块或崩溃恢复。
  压缩池的“重启恢复”靠进程首开数据库时扫描未终态缩池实现，不模拟 WAL 损坏等介质故障。
- 压缩池的选页策略固定为“压缩体积最大优先”、受害者按槽号顺序选取；尚未提供可插拔策略。
- 为了演练清晰，没有加入登录鉴权、多租户权限、CSRF 防护或生产级 WSGI 调优；
  Compose/Gunicorn 适合本机或可信演练网络。
- 没有浏览器端 E2E 截图测试；当前验证由单元/HTTP 测试和 curl 表单流程组成。
- 当前平局策略固定为先搬移后写回；尚未提供“优先写回以保留区外槽”等可选策略。
