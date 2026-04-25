# 小说生成器

#### 介绍

一个开源的小说生成工具，利用 AI 技术帮助创作者快速生成精彩故事，支持多种风格和情节设定，为文学创作带来无限可能。

基于 Flask + OpenAI 兼容 API 构建，支持通过本地大模型（LM Studio）或外部模型 API 生成小说大纲和正文章节，提供流畅的 Web 界面和流式输出体验。

#### 软件架构

```
Fictionist/
├── app.py              # Flask Web 应用主文件
├── main.py             # 命令行生成器入口
├── config.yaml         # 配置文件（API、生成参数等）
├── requirements.txt    # Python 依赖
├── templates/
│   └── index.html      # Web 前端页面
├── utils/
│   ├── llm.py          # LM Studio API 封装
│   └── db.py           # SQLite 数据库封装
├── prompts/
│   ├── outline.j2      # 大纲生成提示词模板
│   └── chapter.j2     # 章节生成提示词模板
└── novel_output/       # 生成的小说输出目录
```

**技术栈：**

- **后端**：Flask（Python Web 框架）
- **前端**：Tailwind CSS + Font Awesome
- **AI 引擎**：OpenAI 兼容 API（支持 LM Studio 本地模型与外部大模型服务）
- **数据库**：SQLite
- **模板引擎**：Jinja2

**主要功能：**

| 功能 | 说明 |
|------|------|
| 大纲生成 | 根据书名、题材、简介自动生成小说大纲 |
| 章节生成 | 逐章生成正文，支持断点续传 |
| 一键生成 | 一次性生成所有章节 |
| 文件导入/导出 | 支持导入已有大纲或章节，也支持下载生成结果 |
| 实时流式输出 | 生成内容实时显示，支持中文渲染 |
| 多模型来源 | 支持本地模型与外部 API 模型一键切换 |

#### 安装教程

1. **安装 LM Studio（可选）**
   - 下载地址：https://lmstudio.ai/
   - 加载适合的小说生成模型（如 Qwen、DeepSeek 等）

2. **配置 Python 环境**
   ```bash
   # 创建虚拟环境（推荐）
   python -m venv venv
   source venv/bin/activate  # Linux/Mac
   # 或 venv\Scripts\activate  # Windows

   # 安装依赖
   pip install -r requirements.txt
   ```

3. **启动 LM Studio（仅本地模式需要）**
   - 打开 LM Studio，加载小说模型
   - 点击 "Server" 选项卡，启动本地 API 服务（默认地址：http://localhost:1234）

4. **配置 config.yaml（本地模式默认配置）**
   - 根据需要修改 `api.base_url` 和 `api.model`
   - 调整 `generation` 中的温度等参数

#### 使用说明

1. **启动 Web 应用**
   ```bash
   python app.py
   ```
   访问 http://localhost:5000

2. **选择模型来源**
   - 选择「本地模型（LM Studio）」：使用本地已加载模型
   - 或选择「外部 API（OpenAI 兼容）」并填写：
     - 外部模型名称（如：`gpt-4o-mini`、`deepseek-chat`、`doubao-seed-character-251128`）
     - API Base URL（如：`https://api.openai.com/v1`）
     - API Key
   - 注意：如果误填了完整接口地址（`.../chat/completions`），程序会自动转换为 Base URL

3. **生成小说大纲**
   - 填写书名、题材标签（如：末日、系统、异能）
   - 填写故事简介
   - 点击「开始生成大纲」

4. **生成正文章节**
   - 切换到「生成正文」标签
   - 选择单个章节点击「开始创作」
   - 或点击「一键生成所有章节」批量生成

5. **命令行模式（可选）**
   ```bash
   # 生成大纲
   python main.py --task outline --title "剑破九霄" --synopsis "一名少年意外获得神秘古剑..."

   # 生成章节
   python main.py --task chapter
   ```
