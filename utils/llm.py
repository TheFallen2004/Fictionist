"""
LM Studio API 封装模块
提供对 LM Studio OpenAI 兼容 API 的调用支持，包括流式输出

主要功能：
1. 非流式调用：适用于短文本生成（如大纲）
2. 流式调用：适用于长文本生成（如章节），实时显示生成进度
3. 错误处理：处理超时、API 错误、重试等异常情况
"""

import os
import time
import logging
import asyncio
from collections import deque
from typing import Optional, Iterator, Any, List, Dict, Callable, Coroutine, Tuple
from pathlib import Path

import yaml
import httpx
from openai import AsyncOpenAI
from openai import APIError, APITimeoutError, RateLimitError

# 配置日志记录器
logger = logging.getLogger(__name__)

class RequestQueue:
    """
    全局请求队列，用于控制对 LM Studio 的并发访问
    """
    def __init__(self):
        self._queue: Optional[asyncio.Queue] = None
        self._processing_lock: Optional[asyncio.Lock] = None
        self._request_counter = 0
        self._request_map: deque = deque() # 用于存储请求ID和回调
        self._active_tasks: Dict[int, asyncio.Task] = {} # 记录正在运行的任务，用于取消

    def _ensure_initialized(self):
        """确保 asyncio 对象在当前循环中初始化"""
        if self._queue is None:
            self._queue = asyncio.Queue()
        if self._processing_lock is None:
            self._processing_lock = asyncio.Lock()

    async def put(self, request_data: Dict[str, Any], callback: Callable[[Dict[str, Any]], Coroutine[Any, Any, None]]) -> int:
        """
        将请求放入队列
        """
        self._ensure_initialized()
        self._request_counter += 1
        request_id = self._request_counter
        
        queue_pos = len(self._request_map)
        self._request_map.append((request_id, callback))
        await self._queue.put((request_id, request_data, callback))
        logger.info(f"请求 {request_id} 已入队，当前排队位置: {queue_pos}")
        
        if queue_pos > 0:
            await callback({"type": "info", "content": f"已加入队列，您前面还有 {queue_pos} 个请求在等待..."})
        else:
            await callback({"type": "info", "content": "已加入队列，正在准备处理..."})
            
        return request_id

    def cancel_request(self, request_id: int):
        """取消排队中或正在运行的请求"""
        logger.info(f"收到取消请求指令: {request_id}")
        
        if request_id in self._active_tasks:
            task = self._active_tasks[request_id]
            task.cancel()
            logger.info(f"已发送取消信号给正在运行的任务: {request_id}")
        
        for i, (req_id, cb) in enumerate(list(self._request_map)):
            if req_id == request_id:
                self._request_map.rotate(-i)
                self._request_map.popleft()
                self._request_map.rotate(i)
                logger.info(f"已从排队映射中移除请求: {request_id}")
                break

    async def process_requests(self):
        """
        持续处理队列中的请求
        """
        self._ensure_initialized()
        while True:
            try:
                request_id, request_data, callback = await self._queue.get()
                logger.info(f"队列处理中心: 正在提取请求 {request_id}")
                
                if not any(req_id == request_id for req_id, _ in self._request_map):
                    logger.info(f"请求 {request_id} 已在处理前被取消，跳过")
                    self._queue.task_done()
                    continue

                async with self._processing_lock:
                    current_map = list(self._request_map)
                    current_proc_idx = -1
                    for idx, (r_id, _) in enumerate(current_map):
                        if r_id == request_id:
                            current_proc_idx = idx
                            break
                    
                    if current_proc_idx == -1:
                        self._queue.task_done()
                        continue

                    _, current_cb = current_map[current_proc_idx]
                    await current_cb({"type": "info", "content": "您的请求正在处理中..."})

                    for i in range(current_proc_idx + 1, len(current_map)):
                        req_id_to_notify, cb_to_notify = current_map[i]
                        relative_pos = i - current_proc_idx
                        await cb_to_notify({"type": "info", "content": f"前面有请求已完成，您当前排在第 {relative_pos} 位..."})

                    try:
                        logger.info(f"开始执行请求 {request_id} 的生成任务")
                        
                        async def run_task():
                            await callback({"type": "process", "data": request_data})

                        task = asyncio.create_task(run_task())
                        self._active_tasks[request_id] = task
                        
                        await task
                        logger.info(f"请求 {request_id} 生成任务完成")
                    except asyncio.CancelledError:
                        logger.warning(f"请求 {request_id} 已被成功中断")
                        try:
                            await callback({"type": "error", "content": "任务已被中断"})
                        except:
                            pass
                    except Exception as e:
                        logger.error(f"处理请求 {request_id} 时发生错误: {e}", exc_info=True)
                        await callback({"type": "error", "content": f"模型响应失败: {str(e)}"})
                    finally:
                        self._active_tasks.pop(request_id, None)
                        for i, (req_id, cb) in enumerate(list(self._request_map)):
                            if req_id == request_id:
                                self._request_map.rotate(-i)
                                self._request_map.popleft()
                                self._request_map.rotate(i)
                                break
                self._queue.task_done()
            except Exception as e:
                logger.error(f"队列处理器发生未知错误: {e}", exc_info=True)
                await asyncio.sleep(1)

# 创建全局请求队列实例
request_queue = RequestQueue()

# 在后台启动队列处理协程
async def start_queue_processor():
    """启动队列处理器"""
    logger.info("队列处理器已启动")
    await request_queue.process_requests()

def load_config(config_path: str = "config.yaml") -> dict:
    """
    加载 YAML 配置文件
    """
    if not os.path.isabs(config_path):
        base_dir = Path(__file__).parent.parent
        config_path = base_dir / config_path

    logger.info(f"正在加载配置文件: {config_path}")

    with open(config_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)
    
    return config


class LMStudioClient:
    """
    LM Studio API 客户端封装类
    """

    def __init__(self, config_path: str = "config.yaml"):
        """
        初始化 LM Studio 客户端
        """
        # 加载配置
        self.config = load_config(config_path)

        # 从配置中提取 API 相关参数
        api_config = self.config["api"]
        gen_config = self.config["generation"]

        # 保存配置，但不立即创建 AsyncOpenAI 客户端
        self.base_url = api_config["base_url"]
        self.timeout = api_config.get("timeout", 120)

        # 保存模型名称
        self.model = api_config["model"]

        # 保存生成参数
        self.temperature = gen_config.get("temperature", 0.8)
        self.max_tokens = gen_config.get("max_tokens", 4096)
        self.repetition_penalty = gen_config.get("repetition_penalty", 1.1)
        self.frequency_penalty = gen_config.get("frequency_penalty", 0.0)
        self.presence_penalty = gen_config.get("presence_penalty", 0.0)
        self.top_p = gen_config.get("top_p", 0.9)

        # 保存最大重试次数
        self.max_retries = api_config.get("max_retries", 3)
        
        self._client: Optional[AsyncOpenAI] = None
        logger.info(f"LM Studio 客户端配置加载完成，模型: {self.model}")

    def _get_client(self) -> AsyncOpenAI:
        """懒加载 AsyncOpenAI 客户端，确保在当前线程的 loop 中运行"""
        if self._client is None:
            self._client = AsyncOpenAI(
                base_url=self.base_url,
                api_key="lm-studio",  # LM Studio 不需要真实的 API key，但 openai 库要求此参数
                timeout=self.timeout  # 请求超时时间
            )
        return self._client

    def _resolve_client_config(self, api_override: Optional[Dict[str, Any]] = None) -> Tuple[str, str, int]:
        """
        解析本次请求应使用的客户端配置（兼容外部 OpenAI 兼容 API）
        """
        if not api_override:
            return self.base_url, "lm-studio", self.timeout

        base_url = (api_override.get("base_url") or "").strip() or self.base_url
        # 用户常会粘贴完整路径 .../chat/completions，这里自动规范为 API 基地址
        if base_url.endswith("/chat/completions"):
            base_url = base_url[: -len("/chat/completions")]
        base_url = base_url.rstrip("/")
        api_key = api_override.get("api_key")
        if api_key is None or str(api_key).strip() == "":
            api_key = "lm-studio"
        timeout = int(api_override.get("timeout", self.timeout))
        return base_url, api_key, timeout

    def _get_client_for_request(self, api_override: Optional[Dict[str, Any]] = None) -> AsyncOpenAI:
        """
        获取本次请求使用的客户端。
        - 无 override 时复用默认懒加载 client
        - 有 override 时创建临时 client（避免污染全局默认 client）
        """
        if not api_override:
            return self._get_client()
        base_url, api_key, timeout = self._resolve_client_config(api_override)
        return AsyncOpenAI(
            base_url=base_url,
            api_key=api_key,
            timeout=timeout
        )

    async def generate(
        self,
        prompt: str,
        system_prompt: Optional[str] = None,
        temperature: Optional[float] = None,
        max_tokens: Optional[int] = None,
        stream: bool = True,
        model: Optional[str] = None,
        api_override: Optional[Dict[str, Any]] = None,
        callback: Optional[Callable[[Dict[str, Any]], Coroutine[Any, Any, None]]] = None,
        id_callback: Optional[Callable[[int], None]] = None,
    ) -> int:
        """
        生成文本的核心方法

        Args:
            prompt: 用户输入的提示词
            system_prompt: 系统提示词（可选）
            temperature: 采样温度
            max_tokens: 最大生成 token 数
            stream: 是否使用流式输出
            model: 使用的模型名称
            callback: 状态回调函数
            id_callback: 获取请求ID的回调函数（用于立即获取ID以便后续取消）

        Returns:
            request_id: 请求的唯一标识
        """
        # 构建消息格式
        messages = []
        if system_prompt:
            messages.append({"role": "system", "content": system_prompt})
        messages.append({"role": "user", "content": prompt})

        # 确定生成参数
        gen_params = {
            "model": model if model is not None else self.model,
            "messages": messages,
            "stream": stream,
            "temperature": temperature if temperature is not None else self.temperature,
            "max_tokens": max_tokens if max_tokens is not None else self.max_tokens,
            "frequency_penalty": self.frequency_penalty,
            "presence_penalty": self.presence_penalty,
            "top_p": self.top_p,
            "_api_override": api_override or None,
        }

        # 为了实现非阻塞的生成，我们需要一个机制来等待队列处理到这个请求
        event = asyncio.Event()
        result_container = {"content": "", "chunks": []}

        async def _internal_queue_callback(status_data: Dict[str, Any]):
            if status_data["type"] == "info" and callback:
                await callback(status_data)
            elif status_data["type"] == "error" and callback:
                await callback(status_data)
            elif status_data["type"] == "process":
                event.set() # 通知可以开始处理了
                # 实际执行生成逻辑
                try:
                    if stream:
                        async for chunk in self._generate_stream_iter_async(status_data["data"]):
                            if callback:
                                await callback({"type": "chunk", "content": chunk})
                            result_container["chunks"].append(chunk)
                        if callback:
                            await callback({"type": "done", "content": "".join(result_container["chunks"])})
                    else:
                        result = await self._generate_non_stream_async(status_data["data"])
                        result_container["content"] = result
                        if callback:
                            await callback({"type": "done", "content": result})
                except asyncio.CancelledError:
                    # 重新抛出以由外层捕获
                    raise
                except Exception as e:
                    logger.error(f"生成失败: {e}")
                    if callback:
                        await callback({"type": "error", "content": f"生成失败: {e}"})

        # 将请求放入队列
        request_id = await request_queue.put(gen_params, _internal_queue_callback)
        
        # 立即通过回调返回 ID
        if id_callback:
            id_callback(request_id)
        
        # 等:待队列通知可以开始处理
        try:
            await event.wait()
        except asyncio.CancelledError:
            logger.info(f"请求 {request_id} 在等待队列时被取消")
            raise

        return request_id

    async def _generate_stream_iter_async(self, params: dict) -> Iterator[str]:
        """
        流式生成迭代器
        """
        request_params = dict(params)
        api_override = request_params.pop("_api_override", None)
        client = self._get_client_for_request(api_override)
        stream = None
        try:
            for attempt in range(self.max_retries + 1):
                try:
                    stream = await client.chat.completions.create(**request_params)
                    async for chunk in stream:
                        if chunk.choices and chunk.choices[0].delta.content:
                            yield chunk.choices[0].delta.content
                    return
                except (APIError, APITimeoutError, httpx.ConnectError, httpx.RemoteProtocolError) as e:
                    logger.error(f"流式迭代错误 (尝试 {attempt + 1}): {str(e)}")
                    if attempt == self.max_retries:
                        raise Exception(f"连接模型 API 失败: {str(e)}")
                    await asyncio.sleep(1)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.error(f"流式生成发生错误: {str(e)}")
            raise
        finally:
            if stream and hasattr(stream, 'close'):
                pass

    async def _generate_non_stream_async(self, params: dict) -> str:
        """
        非流式生成
        """
        request_params = dict(params)
        api_override = request_params.pop("_api_override", None)
        client = self._get_client_for_request(api_override)
        for attempt in range(self.max_retries + 1):
            try:
                response = await client.chat.completions.create(**request_params)
                return response.choices[0].message.content
            except Exception as e:
                if attempt < self.max_retries:
                    await asyncio.sleep(2 ** attempt)
                    continue
                raise
        return ""

    async def list_models(self, api_override: Optional[Dict[str, Any]] = None) -> List[str]:
        """
        获取可用的模型列表
        """
        try:
            client = self._get_client_for_request(api_override)
            models_resp = await client.models.list()
            return [m.id for m in models_resp.data]
        except Exception as e:
            logger.error(f"获取模型列表失败: {e}")
            return [self.model]

    async def generate_outline(
        self,
        prompt: str,
        system_prompt: Optional[str] = None,
        model: Optional[str] = None,
        api_override: Optional[Dict[str, Any]] = None,
        stream: bool = True,
        callback: Optional[Callable[[Dict[str, Any]], Coroutine[Any, Any, None]]] = None,
        id_callback: Optional[Callable[[int], None]] = None,
    ) -> int:
        """生成大纲的便捷方法"""
        logger.info("开始生成小说大纲")
        return await self.generate(
            prompt=prompt,
            system_prompt=system_prompt,
            temperature=0.7,
            max_tokens=4096,
            stream=stream,
            model=model,
            api_override=api_override,
            callback=callback,
            id_callback=id_callback
        )

    async def generate_chapter(
        self,
        prompt: str,
        system_prompt: Optional[str] = None,
        model: Optional[str] = None,
        api_override: Optional[Dict[str, Any]] = None,
        stream: bool = True,
        callback: Optional[Callable[[Dict[str, Any]], Coroutine[Any, Any, None]]] = None,
        id_callback: Optional[Callable[[int], None]] = None,
    ) -> int:
        """生成章节的便捷方法"""
        logger.info("开始生成章节内容")
        return await self.generate(
            prompt=prompt,
            system_prompt=system_prompt,
            temperature=0.85,
            max_tokens=8192,
            stream=stream,
            model=model,
            api_override=api_override,
            callback=callback,
            id_callback=id_callback
        )
