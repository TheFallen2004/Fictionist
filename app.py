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

# 全局任务映射，用于记录每个用户当前活跃的任务ID
# 格式: {user_id: {"request_id": rid, "session_id": sid}}
active_user_tasks = {}
# 用于追踪每个用户正在生成的中间内容
active_generation_content = {}
# 缓存每个用户的生成器实例，避免轮询状态时重复初始化 LLM 客户端
generator_cache = {}
generator_cache_lock = threading.Lock()

def cancel_user_active_task(user_id, clear_content: bool = True):
    """如果该用户已经有活跃任务，先停止旧的

    clear_content:
      - True: 终止/抢占任务时清理中间输出（默认）
      - False: 任务自然结束时保留最后输出，便于前端回前台后同步显示
    """
    if user_id in active_user_tasks:
        task_info = active_user_tasks.pop(user_id)
        if clear_content:
            active_generation_content.pop(user_id, None)
        background_loop.call_soon_threadsafe(request_queue.cancel_request, task_info["request_id"])
        return True
    return False

def get_user_id():
    """从请求头中获取用户ID"""
    uid = request.headers.get('X-User-ID')
    if not uid:
        uid = request.args.get('user_id', 'default')
    return uid

def build_api_override(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    从请求载荷中构建外部模型 API 覆盖配置（OpenAI 兼容接口）。
    """
    if not payload:
        return {}
    api_mode = payload.get("api_mode", "local")
    if api_mode != "external":
        return {}

    base_url = (payload.get("external_api_base") or "").strip()
    api_key = (payload.get("external_api_key") or "").strip()
    if not base_url:
        return {}

    return {
        "base_url": base_url,
        "api_key": api_key,
    }

def get_generator(user_id):
    """为特定用户获取生成器实例"""
    with generator_cache_lock:
        generator = generator_cache.get(user_id)
        if generator is None:
            generator = NovelGenerator("config.yaml", user_id=user_id)
            generator_cache[user_id] = generator
        return generator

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
        api_override = build_api_override({
            "api_mode": request.args.get("api_mode", "local"),
            "external_api_base": request.args.get("external_api_base", ""),
            "external_api_key": request.args.get("external_api_key", ""),
        })
        # 在后台循环中运行异步任务，并等待结果（同步等待）
        future = asyncio.run_coroutine_threadsafe(generator.llm.list_models(api_override=api_override), background_loop)
        models = future.result(timeout=10) # 10秒超时
        return jsonify({"success": True, "models": models})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)})

@app.route('/api/status', methods=['GET'])
def get_status():
    """获取当前项目状态（大纲是否存在，已生成章节等）"""
    try:
        user_id = get_user_id()
        session_id = request.headers.get('X-Session-ID') or request.args.get('session_id')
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
        
        # 检查是否有关联的活跃任务
        is_running = user_id in active_user_tasks
        current_task_session = active_user_tasks.get(user_id, {}).get("session_id")
        
        # 仅查询状态，不在 /api/status 中触发任务取消，避免移动端切屏/刷新导致长任务被误中断
        # 如需接管任务，交由显式的停止接口或后续专用接管接口处理

        return jsonify({
            "success": True,
            "has_outline": has_outline,
            "chapters": chapters,
            "existing_chapters": existing_chapters,
            "project_info": outline,
            "is_generating": is_running,
            "current_content": active_generation_content.get(user_id, "")
        })
    except Exception as e:
        return jsonify({"success": False, "error": str(e)})

@app.route('/api/stop_generation', methods=['GET', 'POST'])
def stop_generation():
    """停止指定用户的生成任务"""
    try:
        user_id = request.headers.get('X-User-ID') or request.args.get('user_id')
        session_id = request.headers.get('X-Session-ID') or request.args.get('session_id')
        
        if not user_id:
            return jsonify({"success": False, "error": "Missing user_id"}), 400
            
        if cancel_user_active_task(user_id):
            logger.info(f"收到停止指令 (Session: {session_id})，用户 {user_id} 的任务已停止。")
            return jsonify({"success": True, "message": "任务已停止"})
        return jsonify({"success": True, "message": "没有正在运行的任务"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)})

@app.route('/api/generate_outline', methods=['POST'])
def generate_outline():
    """生成大纲"""
    data = request.json
    user_id = get_user_id()
    session_id = request.headers.get('X-Session-ID') or request.args.get('session_id')
    generator = get_generator(user_id)
    
    title, synopsis, desc, model = data.get('title'), data.get('synopsis'), data.get('desc', ''), data.get('model')
    api_override = build_api_override(data)

    if not title or not synopsis:
        return jsonify({"success": False, "error": "标题和简介不能为空"})

    # 停止同一用户的旧任务
    cancel_user_active_task(user_id)

    msg_queue = queue.Queue()
    request_id_container = {"id": None}

    def stream_outline():
        try:
            yield f"data: {json.dumps({'type': 'info', 'content': '正在连接本地模型并准备大纲生成...'})}\n\n"
            full_content = ""

            async def queue_callback(status_data: Dict[str, Any]):
                nonlocal full_content
                if status_data["type"] == "chunk":
                    full_content += status_data["content"]
                    active_generation_content[user_id] = full_content
                
                msg_queue.put(status_data)
                
                if status_data["type"] in ["done", "error"]:
                    if status_data["type"] == "done":
                        # 大纲重生成成功后，旧章节作废并重置为待创作状态
                        db.clear_chapters(user_id)
                        db.save_outline(user_id, full_content)
                    msg_queue.put(None)
                    cancel_user_active_task(user_id, clear_content=False)

            def set_request_id(rid):
                request_id_container["id"] = rid
                active_user_tasks[user_id] = {"request_id": rid, "session_id": session_id}
                logger.info(f"大纲请求已入队 (Session: {session_id})，分配 ID: {rid}")

            async def submit_task():
                template = generator.template_env.get_template("outline.j2")
                prompt = template.render(book_title=title, synopsis=synopsis, desc=desc)
                db.save_project(user_id, title, synopsis, desc)
                await generator.llm.generate_outline(
                    prompt,
                    model=model,
                    api_override=api_override,
                    stream=True,
                    callback=queue_callback,
                    id_callback=set_request_id
                )

            asyncio.run_coroutine_threadsafe(submit_task(), background_loop)
            
            while True:
                try:
                    status_data = msg_queue.get(timeout=1.0)
                    if status_data is None: break
                    yield f"data: {json.dumps(status_data)}\n\n"
                except queue.Empty:
                    yield ": heartbeat\n\n"
        except Exception as e:
            logger.error(f"大纲生成流式中断: {e}")
            yield f"data: {json.dumps({'type': 'error', 'content': f'流式中断: {str(e)}'})}\n\n"
        finally:
            pass

    return Response(stream_outline(), mimetype='text/event-stream')

@app.route('/api/generate_chapter', methods=['POST'])
def generate_chapter():
    """生成指定章节"""
    data = request.json
    user_id = get_user_id()
    session_id = request.headers.get('X-Session-ID') or request.args.get('session_id')
    generator = get_generator(user_id)
    chapter_num, model = int(data.get('chapter_num')), data.get('model')
    api_override = build_api_override(data)

    cancel_user_active_task(user_id)

    msg_queue = queue.Queue()
    request_id_container = {"id": None}

    def stream_chapter():
        try:
            yield f"data: {json.dumps({'type': 'info', 'content': f'正在连接模型并准备创作第 {chapter_num} 章...'})}\n\n"
            
            chapters_info = generator._parse_outline()
            target_chapter = next((c for c in chapters_info if c['number'] == chapter_num), None)
            if not target_chapter:
                yield f"data: {json.dumps({'type': 'error', 'content': '未找到该章节'})}\n\n"
                return

            full_outline = generator._get_outline_content()
            prev_summary = ""
            if chapter_num > 1:
                prev_content = db.get_chapter(user_id, chapter_num-1)
                if prev_content: prev_summary = prev_content[-1000:]

            template = generator.template_env.get_template("chapter.j2")
            prompt = template.render(book_title=target_chapter["book_title"], chapter_title=target_chapter["title"], chapter_number=chapter_num, previous_summary=prev_summary, outline=full_outline)
            full_content = ""

            async def queue_callback(status_data: Dict[str, Any]):
                nonlocal full_content
                if status_data["type"] == "chunk":
                    full_content += status_data["content"]
                    active_generation_content[user_id] = full_content
                
                msg_queue.put(status_data)
                
                if status_data["type"] in ["done", "error"]:
                    if status_data["type"] == "done":
                        db.save_chapter(user_id, chapter_num, target_chapter["title"], full_content)
                    msg_queue.put(None)
                    cancel_user_active_task(user_id, clear_content=False)

            def set_request_id(rid):
                request_id_container["id"] = rid
                active_user_tasks[user_id] = {"request_id": rid, "session_id": session_id}
                logger.info(f"章节请求已入队 (Session: {session_id})，分配 ID: {rid}")

            async def submit_task():
                await generator.llm.generate_chapter(
                    prompt,
                    model=model,
                    api_override=api_override,
                    stream=True,
                    callback=queue_callback,
                    id_callback=set_request_id
                )

            asyncio.run_coroutine_threadsafe(submit_task(), background_loop)
            
            while True:
                try:
                    status_data = msg_queue.get(timeout=1.0)
                    if status_data is None: break
                    yield f"data: {json.dumps(status_data)}\n\n"
                except queue.Empty:
                    yield ": heartbeat\n\n"
        except Exception as e:
            logger.error(f"章节生成流式中断: {e}")
            yield f"data: {json.dumps({'type': 'error', 'content': f'生成中断: {str(e)}'})}\n\n"
        finally:
            pass

    return Response(stream_chapter(), mimetype='text/event-stream')

@app.route('/api/generate_all_chapters', methods=['POST'])
def generate_all_chapters():
    """一键生成所有章节"""
    user_id = get_user_id()
    session_id = request.headers.get('X-Session-ID') or request.args.get('session_id')
    payload = request.json or {}
    generator, model = get_generator(user_id), payload.get('model')
    api_override = build_api_override(payload)
    
    cancel_user_active_task(user_id)
    msg_queue = queue.Queue()

    async def run_all_chapters_in_background():
        try:
            chapters_info = generator._parse_outline()
            existing = generator._get_existing_chapters()

            for chapter in chapters_info:
                c_num = chapter["number"]
                if c_num in existing:
                    continue

                chapter_title = chapter["title"]
                msg_queue.put({"type": "info", "content": f">>> 正在一键生成：第 {c_num} 章 {chapter_title}"})

                chapter_done = asyncio.Event()
                content_holder = {"full_content": ""}

                async def callback(status_data, chapter_num=c_num, title=chapter_title):
                    try:
                        if status_data["type"] == "chunk":
                            content_holder["full_content"] += status_data["content"]
                            active_generation_content[user_id] = content_holder["full_content"]
                        msg_queue.put(status_data)
                        if status_data["type"] in ["done", "error"]:
                            if status_data["type"] == "done":
                                db.save_chapter(user_id, chapter_num, title, content_holder["full_content"])
                            chapter_done.set()
                    except Exception as cb_err:
                        logger.error(f"一键生成回调异常（第 {chapter_num} 章）: {cb_err}")
                        msg_queue.put({"type": "error", "content": f"第 {chapter_num} 章处理失败: {cb_err}"})
                        chapter_done.set()

                def set_rid(rid, chapter_num=c_num):
                    active_user_tasks[user_id] = {"request_id": rid, "session_id": session_id}
                    logger.info(f"一键生成请求已入队 (Session: {session_id})，章节: {chapter_num}，分配 ID: {rid}")

                full_outline = generator._get_outline_content()
                prev_summary = ""
                if c_num > 1:
                    prev_c = db.get_chapter(user_id, c_num - 1)
                    if prev_c:
                        prev_summary = prev_c[-1000:]

                template = generator.template_env.get_template("chapter.j2")
                prompt = template.render(
                    book_title=chapter["book_title"],
                    chapter_title=chapter["title"],
                    chapter_number=c_num,
                    previous_summary=prev_summary,
                    outline=full_outline
                )

                await generator.llm.generate_chapter(
                    prompt,
                    model=model,
                    api_override=api_override,
                    stream=True,
                    callback=callback,
                    id_callback=set_rid
                )
                await chapter_done.wait()

                # 若被用户主动停止，不继续后续章节
                if user_id not in active_user_tasks:
                    msg_queue.put({"type": "info", "content": "任务已停止"})
                    break

                existing = generator._get_existing_chapters()

            if user_id in active_user_tasks:
                msg_queue.put({"type": "done", "content": "所有章节已生成完毕！"})
        except Exception as e:
            logger.error(f"一键生成异常: {e}", exc_info=True)
            msg_queue.put({"type": "error", "content": str(e)})
        finally:
            cancel_user_active_task(user_id, clear_content=False)
            msg_queue.put(None)

    asyncio.run_coroutine_threadsafe(run_all_chapters_in_background(), background_loop)

    def stream_all():
        try:
            while True:
                try:
                    status_data = msg_queue.get(timeout=1.0)
                    if status_data is None:
                        break
                    yield f"data: {json.dumps(status_data)}\n\n"
                except queue.Empty:
                    yield ": heartbeat\n\n"
        except Exception as e:
            yield f"data: {json.dumps({'type': 'error', 'content': str(e)})}\n\n"
        finally:
            pass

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
        # 导入新大纲后，旧章节内容不再匹配，应重置章节状态
        db.clear_chapters(user_id)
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
