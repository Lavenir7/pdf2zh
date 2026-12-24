# pdf2zh

> [!note]
>
> 基于 [PDFMathTranslate](https://github.com/PDFMathTranslate/PDFMathTranslate) 改造，主要优化了 MCP Server | 自用

## Docker 部署

### 部署说明

- 目录结构

```txt
docker/pdf2zh/
├── data
│   ├── cache
│   │   ├── mcp
│   │   └── web
│   ├── config
│   │   └── web
│   ├── mcp
│   └── web
├── cleanup
│   ├── crontabs
│   │   └── root
│   └── run.sh
├── compose.yaml
├── runtime.env
└── mcp.env
```

- 部署

```sh
# 准备
mkdir -p ~/docker/pdf2zh
cd ~/docker/pdf2zh
vim compose.yaml runtime.env mcp.env # 注意修改两个 env 文件
mkdir -p data/{cache/{mcp,web},config/web,mcp,web}
# 创建定时清理任务
mkdir -p cleanup/crontabs
vim cleanup/crontabs/root cleanup/run.sh

# 创建
docker compose up -d
```

### 文件

- `compose.yaml`

```yaml
name: pdf2zh

services:
    pdf2zh-web:
        image: ghcr.io/lavenir7/pdf2zh:1.9.11-mcp-261220
        container_name: pdf2zh-web
        restart: unless-stopped
        ports:
            - "127.0.0.1:7870:7870"
        env_file:
            - runtime.env
        command: ["pdf2zh", "-i", "--serverport", "7870"]
        volumes:
            - ./data/web:/app/pdf2zh_files
            - ./data/cache/web:/root/.cache/pdf2zh
            - ./data/config/web:/root/.config/PDFMathTranslate
        healthcheck:
            test:
                - CMD
                - python
                - -c
                - "import urllib.request; urllib.request.urlopen('http://127.0.0.1:7870/', timeout=5)"
            interval: 30s
            timeout: 10s
            start_period: 120s
            retries: 3
        logging:
            driver: json-file
            options:
                max-size: "10m"
                max-file: "3"

    pdf2zh-mcp:
        image: ghcr.io/lavenir7/pdf2zh:1.9.11-mcp-261220
        container_name: pdf2zh-mcp
        restart: unless-stopped
        ports:
            - "127.0.0.1:3003:3003"
        env_file:
            - runtime.env
            - mcp.env
        command:
            - pdf2zh
            - --mcp
            - --transport
            - http
            - --mcp-host
            - 0.0.0.0
            - --mcp-port
            - "3003"
        volumes:
            - ./data/mcp:/data/mcp
            - ./data/cache/mcp:/root/.cache/pdf2zh
        healthcheck:
            test:
                - CMD
                - python
                - -c
                - "import urllib.request; urllib.request.urlopen('http://127.0.0.1:3003/jobs', timeout=5)"
            interval: 30s
            timeout: 10s
            start_period: 120s
            retries: 3
        logging:
            driver: json-file
            options:
                max-size: "10m"
                max-file: "3"

    pdf2zh-cleanup:
        image: alpine:3.22
        container_name: pdf2zh-cleanup
        restart: unless-stopped
        environment:
            TZ: Asia/Shanghai
            WEB_APPLY: "1"
            MCP_APPLY: "1"
        command:
            - /bin/sh
            - -ec
            - |
                apk add --no-cache curl jq tzdata
                exec crond -f -l 8 -L /dev/stdout
        volumes:
            - ./cleanup/crontabs/root:/etc/crontabs/root:ro
            - ./cleanup/run.sh:/opt/cleanup/run.sh:ro
            - ./data/web:/data/web
            - ./data/mcp:/data/mcp:ro
        logging:
            driver: json-file
            options:
                max-size: "10m"
                max-file: "3"
```

- `runtime.env`

```env
PDF2ZH_MCP_FILES_DIR=/data/mcp

# 反向代理的真实 URL
PDF2ZH_PUBLIC_BASE_URL=https://mcp.example.com
```

- `mcp.env`

```env
DEEPSEEK_API_KEY=sk-...
DEEPSEEK_MODEL=deepseek-flash
```

- `cleanup/crontabs/root`

```cron
30 3 * * * /bin/sh /opt/cleanup/run.sh >> /proc/1/fd/1 2>&1
```

- `cleanup/run.sh`

```sh
#!/bin/sh
set -eu
set -o pipefail

WEB=/data/web
MCP=/data/mcp
MCP_URL=http://pdf2zh-mcp:3003/mcp
WEB_APPLY=${WEB_APPLY:-0}
MCP_APPLY=${MCP_APPLY:-0}
CUTOFF=$(($(date +%s) - 7 * 86400))

tmp=$(mktemp -d)
trap 'rm -f "$tmp/headers" "$tmp/body" "$tmp/jobs" "$tmp/list"; rmdir "$tmp"' EXIT

session=
protocol=
request_id=1

# 发送 MCP Streamable HTTP 请求。
post() {
    payload=$1
    set -- -H 'Content-Type: application/json' \
           -H 'Accept: application/json, text/event-stream'
    if [ -n "$session" ]; then
        set -- "$@" -H "Mcp-Session-Id: $session"
    fi
    if [ -n "$protocol" ]; then
        set -- "$@" -H "MCP-Protocol-Version: $protocol"
    fi

    curl -fsS --connect-timeout 5 --max-time 30 \
        -D "$tmp/headers" -o "$tmp/body" \
        "$@" --data-binary "$payload" "$MCP_URL"
}

header() {
    awk -v name="$1" '
        index(tolower($0), tolower(name) ":") == 1 {
            sub(/^[^:]*:[[:space:]]*/, "")
            sub(/\r$/, "")
            print
        }
    ' "$tmp/headers" | tail -n 1
}

result() {
    case "$(header Content-Type)" in
        text/event-stream*)
            awk '/^data:/ { sub(/^data: ?/, ""); sub(/\r$/, ""); print }' \
                "$tmp/body"
            ;;
        *) cat "$tmp/body" ;;
    esac | jq -ces --argjson id "$1" '
        map(select(.id == $id)) |
        if length == 1 and .[0].error == null and
           (.[0].result | type) == "object"
        then .[0].result
        else error("MCP 请求失败或未返回结果")
        end
    '
}

connect_mcp() {
    post '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"pdf2zh-cleanup","version":"1.0"}}}'
    session=$(header Mcp-Session-Id)
    protocol=$(result 1 | jq -er '.protocolVersion')
    post '{"jsonrpc":"2.0","method":"notifications/initialized"}'
}

call_tool() {
    request_id=$((request_id + 1))
    post "$(jq -cn --argjson id "$request_id" --arg tool "$1" \
        --argjson args "$2" \
        '{jsonrpc:"2.0",id:$id,method:"tools/call",
          params:{name:$tool,arguments:$args}}')"
    result "$request_id" | jq -er --arg prefix "$3" '
        if .isError then error("MCP 工具执行失败")
        else
            [.content[]? | select(.type == "text") | .text] | join("\n") |
            if startswith($prefix) then . else error(.) end
        end
    '
}

snapshot_jobs() {
    : > "$tmp/jobs"
    for dir in "$MCP"/.jobs/*; do
        [ -d "$dir" ] || continue
        # 记录缺失、无法解析或来源不明时，停止本轮 MCP 清理。
        jq -ce --arg id "${dir##*/}" '
            if .job_id == $id and ($id | test("^[0-9a-f]{24}$")) and
               (.runs | type) == "array" and
               (.source == "url" or
                (.source == "upload" and
                 ((.source_upload // .pdf_filename) |
                  type == "string" and length > 0)))
            then . else error("无法识别的任务记录: " + $id) end
        ' "$dir/job.json" >> "$tmp/jobs"
    done
}

echo "[$(date)] cleanup: WEB_APPLY=$WEB_APPLY MCP_APPLY=$MCP_APPLY"

# Web：只处理顶层、修改超过 7 天的 PDF。不做归档。
find "$WEB" -maxdepth 1 -type f -name '*.pdf' -mmin +10080 -print0 > "$tmp/list"
while IFS= read -r -d '' file; do
    printf 'Web 候选：%s\n' "$file"
    if [ "$WEB_APPLY" = 1 ] && [ -f "$file" ] && [ ! -L "$file" ]; then
        # 删除前再检查一次文件年龄。
        if [ "$(stat -c %Y -- "$file")" -lt "$CUTOFF" ]; then
            rm -- "$file"
        fi
    fi
done < "$tmp/list"

# MCP：先筛任务，再根据仍保留的任务筛上传源文件。
if [ ! -d "$MCP/.jobs" ]; then
    echo '未找到 .jobs，跳过本轮 MCP 清理。'
    exit 0
fi

snapshot_jobs
if [ "$MCP_APPLY" = 1 ]; then
    jq -se 'all(.[];
        (.status != "queued" and .status != "running") and
        all(.runs[]; .status != "queued" and .status != "running")
    )' "$tmp/jobs" >/dev/null || {
        echo '存在排队或运行中的任务，取消本轮 MCP 清理。' >&2
        exit 1
    }
    connect_mcp
fi

jq -r --argjson cutoff "$CUTOFF" '
    select(.status == "succeeded" or .status == "failed") |
    select(all(.runs[]; .status != "queued" and .status != "running")) |
    select((.runs[-1].finished_at | type) == "number") |
    select(.runs[-1].finished_at < $cutoff) | .job_id
' "$tmp/jobs" > "$tmp/list"

while IFS= read -r job_id; do
    printf 'MCP 任务候选：%s\n' "$job_id"
    if [ "$MCP_APPLY" = 1 ]; then
        args=$(jq -cn --arg id "$job_id" '{job_id:$id,delete_upload:false}')
        call_tool delete_translation "$args" "Deleted job $job_id "
        [ ! -e "$MCP/.jobs/$job_id" ] || {
            echo "任务目录仍存在：$job_id；停止清理。" >&2
            exit 1
        }
    fi
done < "$tmp/list"

[ -d "$MCP/.tempfiles" ] || exit 0
snapshot_jobs
find "$MCP/.tempfiles" -maxdepth 1 -type f -mmin +10080 -print0 > "$tmp/list"
while IFS= read -r -d '' file; do
    filename=${file##*/}
    referenced=$(jq -s --arg name "$filename" '
        any(.[]; .source == "upload" and
                 (.source_upload // .pdf_filename) == $name)
    ' "$tmp/jobs")
    [ "$referenced" = false ] || continue

    printf 'MCP 上传候选：%s\n' "$filename"
    if [ "$MCP_APPLY" = 1 ]; then
        args=$(jq -cn --arg name "$filename" '{filename:$name}')
        call_tool delete_upload "$args" 'Deleted uploaded file '
    fi
done < "$tmp/list"
```
