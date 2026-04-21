from flask import Flask, render_template, request, Response, jsonify, send_file
import json
import os
from pathlib import Path
import asyncio
import threading
import queue
from utils.llm import LMStudioClient, load_config, start_queue_processor, request_queue
from main import NovelGenerator
import logging
import io
from typing import Dict, Any
from utils.db import db

app = Flask(__name__)
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# 全局 asyncio 事件循环
background_loop = asyncio.new_event_loop()
loop_ready = threading.Event()

def start_async_loop(loop):
    """在后台线程运行事件循环"""
    asyncio.set_event_loop(loop)
    # 启动队列处理器
    loop.create_task(start_queue_processor())
    # 标记就绪
    loop_ready.set()
    loop.run_forever()

# 启动后台线程
loop_thread = threading.Thread(target=start_async_loop, args=(background_loop,), daemon=True)
loop_thread.start()

# 等待后台循环就绪
loop_ready.wait(timeout=5)

def get_user_id():
    """从请求头中获取用户ID"""
    uid = request.headers.get('X-User-ID')
    if not uid:
        uid = request.args.get('user_id', 'default')
    return uid

def get_generator(user_id):
    """为特定用户获取生成器实例"""
    return NovelGenerator("config.yaml", user_id=user_id)

@app.route('/')
def index():
    """渲染主页"""
    return render_template('index.html')

@app.route('/api/models', methods=['GET'])
def get_models():
    """获取可用模型列表"""
    try:
        user_id = get_user_id()
        generator = get_generator(user_id)
        # 在后台循环中运行异步任务，并等待结果（同步等待）
        future = asyncio.run_coroutine_threadsafe(generator.llm.list_models(), background_loop)
        models = future.result(timeout=10) # 10秒超时
        return jsonify({"success": True, "models": models})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)})

@app.route('/api/status', methods=['GET'])
def get_status():
    """获取当前项目状态（大纲是否存在，已生成章节等）"""
    try:
        user_id = get_user_id()
        generator = get_generator(user_id)
        
        outline = db.get_project(user_id)
        has_outline = outline is not None and outline.get("outline") is not None
        
        chapters = []
        if has_outline:
            try:
                chapters = generator._parse_outline()
            except:
                pass
        
        existing_chapters = generator._get_existing_chapters()
        
        return jsonify({
            "success": True,
            "has_outline": has_outline,
            "chapters": chapters,
            "existing_chapters": existing_chapters,
            "project_info": outline
        })
    except Exception as e:
        return jsonify({"success": False, "error": str(e)})

@app.route('/api/generate_outline', methods=['POST'])
def generate_outline():
    """生成大纲"""
    data = request.json
    user_id = get_user_id()
    generator = get_generator(user_id)
    
    title = data.get('title')
    synopsis = data.get('synopsis')
    desc = data.get('desc', '')
    model = data.get('model')

    if not title or not synopsis:
        return jsonify({"success": False, "error": "标题和简介不能为空"})

    # 使用同步队列来桥接异步回调和同步流式响应
    msg_queue = queue.Queue()
    request_id_container = {"id": None}

    def stream_outline():
        try:
            # 立即发送一个心跳包
            yield f"data: {json.dumps({'type': 'info', 'content': '正在连接本地模型并准备大纲生成...'})}\n\n"
            
            full_content = ""

            # 异步回调函数：在后台循环中运行
            async def queue_callback(status_data: Dict[str, Any]):
                nonlocal full_content
                if status_data["type"] == "chunk":
                    full_content += status_data["content"]
                
                # 将消息放入同步队列 (线程安全)
                msg_queue.put(status_data)
                
                if status_data["type"] == "done":
                    # 保存大纲到数据库
                    db.save_outline(user_id, full_content)
                    # 放入 None 表示结束
                    msg_queue.put(None)
                elif status_data["type"] == "error":
                    msg_queue.put(None)

            # 将生成任务提交给后台循环线程 (启用 stream=True 以支持流式)
            # 使用 id_callback 立即获取 request_id，确保排队时也能取消
            def set_request_id(rid):
                request_id_container["id"] = rid
                logger.info(f"大纲请求已入队，分配 ID: {rid}")

            async def submit_task():
                template = generator.template_env.get_template("outline.j2")
                prompt = template.render(book_title=title, synopsis=synopsis, desc=desc)
                # 保存项目信息
                db.save_project(user_id, title, synopsis, desc)
                await generator.llm.generate_outline(
                    prompt, 
                    model=model, 
                    stream=True, 
                    callback=queue_callback,
                    id_callback=set_request_id
                )

            asyncio.run_coroutine_threadsafe(submit_task(), background_loop)
            
            # 从同步队列中读取消息并 yield
            while True:
                try:
                    # 使用 timeout 来支持发送心跳包
                    status_data = msg_queue.get(timeout=2.0)
                    if status_data is None:
                        break
                    yield f"data: {json.dumps(status_data)}\n\n"
                except queue.Empty:
                    # 发送心跳注释，防止连接超时
                    yield ": heartbeat\n\n"
                
        except Exception as e:
            logger.error(f"大纲生成流式中断: {e}")
            yield f"data: {json.dumps({'type': 'error', 'content': f'流式中断: {str(e)}'})}\n\n"
        finally:
            # 当用户刷新或关闭页面时，Flask 会停止迭代此生成器，进入 finally
            if request_id_container["id"]:
                logger.info(f"检测到客户端断开，正在取消大纲生成任务: {request_id_container['id']}")
                background_loop.call_soon_threadsafe(request_queue.cancel_request, request_id_container["id"])

    return Response(stream_outline(), mimetype='text/event-stream')

@app.route('/api/generate_chapter', methods=['POST'])
def generate_chapter():
    """生成指定章节"""
    data = request.json
    user_id = get_user_id()
    generator = get_generator(user_id)
    
    chapter_num = int(data.get('chapter_num'))
    model = data.get('model')

    # 使用同步队列来桥接异步回调和同步流式响应
    msg_queue = queue.Queue()
    request_id_container = {"id": None}

    def stream_chapter():
        try:
            # 发送心跳包
            yield f"data: {json.dumps({'type': 'info', 'content': f'正在连接模型并准备创作第 {chapter_num} 章...'})}\n\n"
            
            chapters_info = generator._parse_outline()
            target_chapter = next((c for c in chapters_info if c['number'] == chapter_num), None)
            
            if not target_chapter:
                yield f"data: {json.dumps({'type': 'error', 'content': '未找到该章节'})}\n\n"
                return

            # 获取上下文和大纲
            full_outline = generator._get_outline_content()

            prev_summary = ""
            if chapter_num > 1:
                prev_content = db.get_chapter(user_id, chapter_num-1)
                if prev_content:
                    prev_summary = prev_content[-1000:]

            template = generator.template_env.get_template("chapter.j2")
            prompt = template.render(
                book_title=target_chapter["book_title"],
                chapter_title=target_chapter["title"],
                chapter_number=chapter_num,
                previous_summary=prev_summary,
                outline=full_outline
            )

            full_content = ""

            # 异步回调函数：在后台循环中运行
            async def queue_callback(status_data: Dict[str, Any]):
                nonlocal full_content
                if status_data["type"] == "chunk":
                    full_content += status_data["content"]
                
                # 将消息放入同步队列 (线程安全)
                msg_queue.put(status_data)
                
                if status_data["type"] == "done":
                    # 保存章节到数据库
                    db.save_chapter(user_id, chapter_num, target_chapter["title"], full_content)
                    # 放入 None 表示结束
                    msg_queue.put(None)
                elif status_data["type"] == "error":
                    msg_queue.put(None)

            # 将生成任务提交给后台循环线程
            def set_request_id(rid):
                request_id_container["id"] = rid
                logger.info(f"章节请求已入队，分配 ID: {rid}")

            async def submit_task():
                await generator.llm.generate_chapter(
                    prompt, 
                    model=model, 
                    stream=True, 
                    callback=queue_callback,
                    id_callback=set_request_id
                )

            asyncio.run_coroutine_threadsafe(submit_task(), background_loop)
            
            # 从同步队列中读取消息并 yield
            while True:
                try:
                    # 使用 timeout 来支持发送心跳包
                    status_data = msg_queue.get(timeout=2.0)
                    if status_data is None:
                        break
                    yield f"data: {json.dumps(status_data)}\n\n"
                except queue.Empty:
                    # 发送心跳注释
                    yield ": heartbeat\n\n"
             
        except Exception as e:
            logger.error(f"章节生成流式中断: {e}")
            yield f"data: {json.dumps({'type': 'error', 'content': f'生成中断: {str(e)}'})}\n\n"
        finally:
            # 当用户刷新或关闭页面时，Flask 会停止迭代此生成器，进入 finally
            if request_id_container["id"]:
                logger.info(f"检测到客户端断开，正在取消章节生成任务: {request_id_container['id']}")
                background_loop.call_soon_threadsafe(request_queue.cancel_request, request_id_container["id"])

    return Response(stream_chapter(), mimetype='text/event-stream')

@app.route('/api/generate_all_chapters', methods=['POST'])
def generate_all_chapters():
    """一键生成所有章节"""
    user_id = get_user_id()
    generator = get_generator(user_id)
    model = request.json.get('model')
    
    msg_queue = queue.Queue()
    request_id_container = {"id": None}
    
    def stream_all():
        try:
            chapters_info = generator._parse_outline()
            existing = generator._get_existing_chapters()
            
            for chapter in chapters_info:
                c_num = chapter["number"]
                if c_num in existing: continue
                
                # 开始生成单章
                info_content = f">>> 正在一键生成：第 {c_num} 章 {chapter['title']}"
                yield f"data: {json.dumps({'type': 'info', 'content': info_content})}\n\n"
                
                # 这里的逻辑需要类似 generate_chapter，但要在循环中等待
                # 我们使用一个 Event 来同步
                chapter_done = threading.Event()
                full_content = ""

                async def callback(status_data):
                    nonlocal full_content
                    if status_data["type"] == "chunk":
                        full_content += status_data["content"]
                    msg_queue.put(status_data)
                    if status_data["type"] in ["done", "error"]:
                        if status_data["type"] == "done":
                            db.save_chapter(user_id, c_num, chapter["title"], full_content)
                        chapter_done.set()

                def set_rid(rid): request_id_container["id"] = rid

                # 准备提示词并提交
                full_outline = generator._get_outline_content()
                prev_summary = ""
                if c_num > 1:
                    prev_c = db.get_chapter(user_id, c_num-1)
                    if prev_c: prev_summary = prev_c[-1000:]
                
                template = generator.template_env.get_template("chapter.j2")
                prompt = template.render(
                    book_title=chapter["book_title"],
                    chapter_title=chapter["title"],
                    chapter_number=c_num,
                    previous_summary=prev_summary,
                    outline=full_outline
                )

                asyncio.run_coroutine_threadsafe(
                    generator.llm.generate_chapter(prompt, model=model, stream=True, callback=callback, id_callback=set_rid),
                    background_loop
                )

                # 等待这一章完成
                while not chapter_done.is_set():
                    try:
                        status_data = msg_queue.get(timeout=1.0)
                        yield f"data: {json.dumps(status_data)}\n\n"
                    except queue.Empty:
                        yield ": heartbeat\n\n"
            
            yield f"data: {json.dumps({'type': 'done', 'content': '所有章节已生成完毕！'})}\n\n"
        except Exception as e:
            yield f"data: {json.dumps({'type': 'error', 'content': str(e)})}\n\n"
        finally:
            if request_id_container["id"]:
                background_loop.call_soon_threadsafe(request_queue.cancel_request, request_id_container["id"])

    return Response(stream_all(), mimetype='text/event-stream')

@app.route('/api/download/full', methods=['GET'])
def download_full():
    """下载全文"""
    user_id = get_user_id()
    proj = db.get_project(user_id)
    if not proj: return "项目不存在", 404
    
    chapters = db.get_all_chapters(user_id)
    full_text = f"# {proj['title']}\n\n## 简介\n{proj['synopsis']}\n\n"
    for c in chapters:
        full_text += f"## 第{c['number']}章 {c['title']}\n\n{c['content']}\n\n"
    
    mem = io.BytesIO()
    mem.write(full_text.encode('utf-8'))
    mem.seek(0)
    
    # return send_file(mem, as_attachment=True, download_name=f"{proj['title']}_全文.md", mimetype='text/markdown')
    return send_file(mem, as_attachment=True, download_name=f"{proj['title']}_全文.txt", mimetype='text/plain')

@app.route('/api/download/outline', methods=['GET'])
def download_outline():
    """下载大纲文件"""
    user_id = get_user_id()
    proj = db.get_project(user_id)
    if not proj or not proj.get("outline"):
        return jsonify({"success": False, "error": "大纲文件不存在"}), 404
    
    mem = io.BytesIO()
    mem.write(proj["outline"].encode('utf-8'))
    mem.seek(0)
    # return send_file(mem, as_attachment=True, download_name='outline.md', mimetype='text/markdown')
    return send_file(mem, as_attachment=True, download_name='outline.txt', mimetype='text/plain')

@app.route('/api/download/chapter/<int:num>', methods=['GET'])
def download_chapter(num):
    """下载指定章节文件"""
    user_id = get_user_id()
    content = db.get_chapter(user_id, num)
    if not content:
        return jsonify({"success": False, "error": f"第 {num} 章文件不存在"}), 404
    
    mem = io.BytesIO()
    mem.write(content.encode('utf-8'))
    mem.seek(0)
    # return send_file(mem, as_attachment=True, download_name=f"第{num}章.md", mimetype='text/markdown')
    return send_file(mem, as_attachment=True, download_name=f"第{num}章.txt", mimetype='text/plain')

@app.route('/api/upload/outline', methods=['POST'])
def upload_outline():
    """上传（导入）大纲文件"""
    user_id = get_user_id()
    if 'file' not in request.files:
        return jsonify({"success": False, "error": "未提供文件"}), 400
    
    file = request.files['file']
    if file.filename == '':
        return jsonify({"success": False, "error": "未选择文件"}), 400

    try:
        content = file.read().decode('utf-8')
        db.save_outline(user_id, content)
        return jsonify({"success": True, "message": "大纲导入成功"})
    except Exception as e:
        return jsonify({"success": False, "error": f"导入失败: {str(e)}"}), 500

@app.route('/api/upload/chapter', methods=['POST'])
def upload_chapter():
    """上传（导入）正文章节"""
    user_id = get_user_id()
    if 'file' not in request.files:
        return jsonify({"success": False, "error": "未提供文件"}), 400
    
    file = request.files['file']
    chapter_num = request.form.get('chapter_num')
    
    if not chapter_num:
        return jsonify({"success": False, "error": "未指定章节编号"}), 400
    
    try:
        content = file.read().decode('utf-8')
        db.save_chapter(user_id, int(chapter_num), f"第{chapter_num}章", content)
        return jsonify({"success": True, "message": f"第 {chapter_num} 章导入成功"})
    except Exception as e:
        return jsonify({"success": False, "error": f"导入失败: {str(e)}"}), 500

if __name__ == '__main__':
    # 允许局域网访问，关闭 use_reloader 以防止保存文件时服务器重启
    app.run(host='0.0.0.0', port=5000, debug=True, use_reloader=False)
