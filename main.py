"""
AI 小说生成器 - 主程序入口
支持生成大纲和逐章生成正文，并支持断点续传功能。

运行示例：
1. 生成大纲：python main.py --task outline --title "剑破九霄" --synopsis "一名少年意外获得神秘古剑，从此踏上逆天改命之路。"
2. 生成章节：python main.py --task chapter
"""

import argparse
import logging
import re
import asyncio
from pathlib import Path
from typing import List, Dict, Any, Optional, Callable, Coroutine

from jinja2 import Environment, FileSystemLoader
from dotenv import load_dotenv

from utils.llm import LMStudioClient, load_config, start_queue_processor
from utils.db import db

# 加载环境变量（如需 API Key 可在此配置）
load_dotenv()

# 配置日志
def setup_logging(config: dict):
    """
    配置日志级别和格式
    """
    log_level = config.get("logging", {}).get("level", "INFO")
    logging.basicConfig(
        level=getattr(logging, log_level),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    )

def read_file_robustly(file_path: str) -> str:
    """
    健壮地读取文件内容，尝试多种编码 (UTF-8, GBK 等)
    """
    # 尝试多种编码顺序
    encodings = ["utf-8-sig", "gbk", "utf-16"]
    
    for enc in encodings:
        try:
            with open(file_path, "r", encoding=enc) as f:
                return f.read().strip()
        except UnicodeDecodeError:
            continue
    
    # 如果都失败了，使用 utf-8 并忽略错误（最后手段）
    with open(file_path, "r", encoding="utf-8", errors="ignore") as f:
        return f.read().strip()

class NovelGenerator:
    """
    小说生成器核心类 (支持多用户隔离)
    """
    def __init__(self, config_path: str = "config.yaml", user_id: str = "default"):
        # 加载配置
        self.config = load_config(config_path)
        setup_logging(self.config)
        self.logger = logging.getLogger(__name__)
        self.user_id = user_id

        # 初始化 LLM 客户端
        self.llm = LMStudioClient(config_path)

        # 初始化 Jinja2 模板环境
        self.template_env = Environment(loader=FileSystemLoader("prompts"))

        # 设置输出路径 (兼容性保留，主要使用数据库)
        self.output_dir = Path(self.config["output"]["novel_dir"])
        self.output_dir.mkdir(exist_ok=True)

    async def generate_outline(self, title: str, synopsis: str, desc: str = ""):
        """
        生成并保存大纲 (数据库)
        """
        template = self.template_env.get_template("outline.j2")
        prompt = template.render(
            book_title=title,
            synopsis=synopsis,
            desc=desc,
        )

        # 保存项目信息到数据库
        db.save_project(self.user_id, title, synopsis, desc)

        # 定义一个简单的回调函数，用于命令行输出排队信息
        async def cli_callback(status_data: Dict[str, Any]):
            if status_data["type"] == "info":
                print(f"\r[队列信息] {status_data['content']}", end="", flush=True)
            elif status_data["type"] == "done":
                print("\n[完成] 大纲生成完毕。")
            elif status_data["type"] == "error":
                print(f"\n[错误] {status_data['content']}")

        # 调用 LLM 生成大纲
        outline_content = await self.llm.generate_outline(prompt, stream=False, callback=cli_callback)

        # 保存到数据库
        db.save_outline(self.user_id, outline_content)

        self.logger.info(f"用户 {self.user_id} 的大纲已成功生成并保存至数据库")
        print(f"\n[成功] 大纲已生成！已保存至数据库")

    def _get_outline_content(self) -> str:
        """从数据库获取大纲内容"""
        proj = db.get_project(self.user_id)
        return proj["outline"] if proj and proj["outline"] else ""

    def _parse_outline(self) -> List[Dict]:
        """
        解析数据库中的 Markdown 大纲内容
        """
        content = self._get_outline_content()
        if not content:
            raise FileNotFoundError(f"用户 {self.user_id} 的大纲不存在。")

        # 提取书名
        book_title = "未知书名"
        title_match = re.search(r"^#\s+(.+)$", content, re.MULTILINE)
        if title_match:
            book_title = title_match.group(1).strip()

        # 正则匹配章节标题
        # 匹配以 ## 开头，包含“第x章”或数字编号的行
        chapters = []
        pattern = r"##\s+(第[一二三四五六七八九十百千万\d]+章[:：\s]*.*)"
        matches = re.findall(pattern, content)

        for i, title in enumerate(matches, 1):
            chapters.append({
                "number": i,
                "title": title.strip(),
                "book_title": book_title
            })

        return chapters

    def _get_existing_chapters(self) -> List[int]:
        """从数据库获取已生成的章节编号"""
        chapters = db.get_all_chapters(self.user_id)
        return [c["number"] for c in chapters]

    async def generate_chapters(self):
        """
        逐章生成正文 (命令行/后台执行)
        """
        # 1. 解析大纲
        try:
            chapters_info = self._parse_outline()
        except Exception as e:
            self.logger.error(f"解析大纲失败: {e}")
            return

        if not chapters_info:
            self.logger.warning("在大纲中未找到任何章节信息。")
            return

        # 2. 检查断点
        existing_chapters = self._get_existing_chapters()
        self.logger.info(f"检测到已生成章节: {existing_chapters}")
        
        full_outline = self._get_outline_content()

        # 3. 循环生成每一章
        for chapter in chapters_info:
            c_num = chapter["number"]
            c_title = chapter["title"]
            
            if c_num in existing_chapters:
                continue

            self.logger.info(f"正在生成第 {c_num} 章: {c_title}")
            print(f"\n>>> 正在创作：{c_title} ...")

            # 获取上一章的摘要
            prev_summary = ""
            if c_num > 1:
                prev_content = db.get_chapter(self.user_id, c_num-1)
                if prev_content:
                    prev_summary = prev_content[-1000:] 

            # 准备提示词
            template = self.template_env.get_template("chapter.j2")
            prompt = template.render(
                book_title=chapter["book_title"],
                chapter_title=c_title,
                chapter_number=c_num,
                previous_summary=prev_summary,
                outline=full_outline
            )

            chapter_content = ""
            async def cli_chapter_callback(status_data: Dict[str, Any]):
                nonlocal chapter_content
                if status_data["type"] == "info":
                    print(f"\r[队列信息] {status_data['content']}", end="", flush=True)
                elif status_data["type"] == "chunk":
                    chapter_content += status_data["content"]
                    print(status_data["content"], end="", flush=True)
                elif status_data["type"] == "done":
                    # 保存到数据库
                    db.save_chapter(self.user_id, c_num, c_title, chapter_content)
                    print("\n[完成] 章节生成完毕。")
                elif status_data["type"] == "error":
                    print(f"\n[错误] {status_data['content']}")

            try:
                await self.llm.generate_chapter(prompt, stream=True, callback=cli_chapter_callback)
            except Exception as e:
                self.logger.error(f"生成第 {c_num} 章时出错: {e}")
                break 

async def main_async():
    parser = argparse.ArgumentParser(description="AI 小说自动生成器 (LM Studio 驱动)")
    parser.add_argument("--task", choices=["outline", "chapter"], required=True, help="任务类型：outline(生成大纲) 或 chapter(生成章节)")
    parser.add_argument("--title", type=str, help="书名（生成大纲时必填）")
    parser.add_argument("--desc", type=str, default="", help="题材/标签（可选，例如：末日、系统、经营）")
    parser.add_argument("--desc-file", type=str, help="题材/标签文件路径（从文件读取内容）")
    parser.add_argument("--synopsis", type=str, help="简介（生成大纲时必填）")
    parser.add_argument("--synopsis-file", type=str, help="简介文件路径（从文件读取内容）")
    parser.add_argument("--config", type=str, default="config.yaml", help="配置文件路径")

    args = parser.parse_args()
    
    # 处理文件读取逻辑
    final_desc = args.desc
    if args.desc_file:
        try:
            final_desc = read_file_robustly(args.desc_file)
        except Exception as e:
            print(f"[错误] 读取题材文件失败: {e}")
            return

    final_synopsis = args.synopsis
    if args.synopsis_file:
        try:
            final_synopsis = read_file_robustly(args.synopsis_file)
        except Exception as e:
            print(f"[错误] 读取简介文件失败: {e}")
            return

    generator = NovelGenerator(args.config)

    if args.task == "outline":
        if not args.title or not final_synopsis:
            print("[错误] 生成大纲需要提供 --title 和 --synopsis (或 --synopsis-file) 参数。")
            return
        await generator.generate_outline(args.title, final_synopsis, final_desc)
    
    elif args.task == "chapter":
        await generator.generate_chapters()

if __name__ == "__main__":
    asyncio.run(main_async())
