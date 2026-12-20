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
