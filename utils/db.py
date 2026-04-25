import sqlite3
import os
from pathlib import Path
import logging

logger = logging.getLogger(__name__)

class Database:
    """
    小说生成器数据库管理类，支持多用户隔离
    """
    def __init__(self, db_path="novels.db"):
        self.db_path = db_path
        self._init_db()

    def _get_connection(self):
        return sqlite3.connect(self.db_path)

    def _init_db(self):
        """初始化表结构"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            
            # 1. 项目表 (每个用户的生成请求)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS projects (
                    user_id TEXT NOT NULL,
                    title TEXT,
                    synopsis TEXT,
                    desc TEXT,
                    outline TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id)
                )
            ''')
            
            # 2. 章节表 (存储每个项目的章节内容)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS chapters (
                    user_id TEXT NOT NULL,
                    chapter_num INTEGER NOT NULL,
                    title TEXT,
                    content TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, chapter_num)
                )
            ''')
            conn.commit()

    def save_project(self, user_id, title, synopsis, desc):
        """保存项目基础信息"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT OR REPLACE INTO projects (user_id, title, synopsis, desc)
                VALUES (?, ?, ?, ?)
            ''', (user_id, title, synopsis, desc))
            conn.commit()

    def save_outline(self, user_id, outline):
        """保存或更新大纲内容"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE projects SET outline = ? WHERE user_id = ?
            ''', (outline, user_id))
            conn.commit()

    def get_project(self, user_id):
        """获取项目信息"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT title, synopsis, desc, outline FROM projects WHERE user_id = ?', (user_id,))
            row = cursor.fetchone()
            if row:
                return {
                    "title": row[0],
                    "synopsis": row[1],
                    "desc": row[2],
                    "outline": row[3]
                }
            return None

    def save_chapter(self, user_id, chapter_num, title, content):
        """保存或更新章节内容"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT OR REPLACE INTO chapters (user_id, chapter_num, title, content)
                VALUES (?, ?, ?, ?)
            ''', (user_id, chapter_num, title, content))
            conn.commit()

    def get_chapter(self, user_id, chapter_num):
        """获取单个章节内容"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT content FROM chapters WHERE user_id = ? AND chapter_num = ?', (user_id, chapter_num))
            row = cursor.fetchone()
            return row[0] if row else None

    def get_all_chapters(self, user_id):
        """获取该项目所有已生成的章节"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT chapter_num, title, content FROM chapters WHERE user_id = ? ORDER BY chapter_num ASC', (user_id,))
            rows = cursor.fetchall()
            return [{"number": r[0], "title": r[1], "content": r[2]} for r in rows]

    def clear_chapters(self, user_id):
        """清空指定用户的所有章节（保留项目与大纲）"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('DELETE FROM chapters WHERE user_id = ?', (user_id,))
            conn.commit()

    def delete_project(self, user_id):
        """删除项目及相关章节"""
        with self._get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('DELETE FROM projects WHERE user_id = ?', (user_id,))
            cursor.execute('DELETE FROM chapters WHERE user_id = ?', (user_id,))
            conn.commit()

# 全局数据库实例
db = Database()
