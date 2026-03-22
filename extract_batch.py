"""批量视频文案提取脚本"""
import asyncio
import os
import re
import sys
import io
import tempfile
from typing import List
from datetime import datetime
import time

# 设置UTF-8输出
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', line_buffering=True)

# 添加项目路径
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from src.core.video_scraper_client import VideoScraperClient
from src.core.whisper_transcriber import WhisperTranscriber


def fmt_time(seconds: float) -> str:
    """格式化耗时为X分X秒"""
    m = int(seconds) // 60
    s = int(seconds) % 60
    if m > 0:
        return f"{m}分{s}秒"
    return f"{s}秒"


def log(msg: str):
    """带时间戳打印"""
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def extract_urls_from_file(file_path: str) -> List[tuple]:
    """从文件中提取URL，返回(url, title, raw_line)列表"""
    urls = []

    if file_path.endswith('.txt'):
        with open(file_path, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                match = re.search(r'https://[^\s]+', line)
                if match:
                    url = match.group(0)
                    title = line[:match.start()].strip()
                    title = re.sub(r'[【】\[\]]', '', title).strip()
                    urls.append((url, title, line))

    elif file_path.endswith(('.xlsx', '.xls')):
        try:
            import pandas as pd
            df = pd.read_excel(file_path)
            for col in df.columns:
                for value in df[col]:
                    if not __import__('pandas').notna(value):
                        continue
                    value_str = str(value).strip()
                    if not value_str:
                        continue
                    match = re.search(r'https://[^\s]+', value_str)
                    if match:
                        url = match.group(0)
                        title = value_str[:match.start()].strip()
                        title = re.sub(r'[【】\[\]]', '', title).strip()
                        urls.append((url, title, value_str))
        except Exception as e:
            log(f"读取Excel文件失败: {e}")
            return []

    return urls


async def extract_single_video(url: str, url_title: str, raw_line: str, model: str, index: int, total: int,
                               scraper: VideoScraperClient, transcriber: WhisperTranscriber) -> dict:
    """提取单个视频文案，失败自动重试一次"""
    for attempt in range(2):  # 最多2次
        video_path = None
        start_time = time.time()
        retry_str = " [重试]" if attempt > 0 else ""
        try:
            log(f"[{index + 1}/{total}]{retry_str} 开始处理: {url_title or '未知标题'}")
            print(f"[PROGRESS:{index + 1}/{total}:{url_title or '未知标题'}]", flush=True)
            log(f"[{index + 1}/{total}] 链接: {url[:70]}...")

            # 提取视频信息
            log(f"[{index + 1}/{total}] 正在获取视频信息...")
            video_info = await scraper.extract_video_info(url)
            if not video_info.success:
                err = video_info.error or "未知错误"
                elapsed = fmt_time(time.time() - start_time)
                log(f"[{index + 1}/{total}] 获取视频信息失败: {err} (耗时: {elapsed})")
                if attempt == 0:
                    log(f"[{index + 1}/{total}] 5秒后重试...")
                    await asyncio.sleep(5)
                    continue
                return {"success": False, "title": url_title, "raw_line": raw_line, "error": err}

            title = video_info.title or url_title or f"video_{index + 1}"
            log(f"[{index + 1}/{total}] 标题: {title}")

            # 下载视频
            log(f"[{index + 1}/{total}] 正在下载视频...")
            import aiohttp
            temp_dir = tempfile.mkdtemp(prefix="extract_")
            video_path = os.path.join(temp_dir, f"video_{index}.mp4")

            async with aiohttp.ClientSession() as session:
                async with session.get(video_info.video_url) as response:
                    if response.status == 200:
                        with open(video_path, 'wb') as f:
                            async for chunk in response.content.iter_chunked(8192):
                                f.write(chunk)
                        size_mb = os.path.getsize(video_path) / 1024 / 1024
                        log(f"[{index + 1}/{total}] 视频下载完成: {size_mb:.2f} MB")
                    else:
                        err = f"HTTP {response.status}"
                        elapsed = fmt_time(time.time() - start_time)
                        log(f"[{index + 1}/{total}] 下载失败: {err} (耗时: {elapsed})")
                        if attempt == 0:
                            log(f"[{index + 1}/{total}] 5秒后重试...")
                            await asyncio.sleep(5)
                            continue
                        return {"success": False, "title": url_title, "raw_line": raw_line, "error": err}

            # 转录
            log(f"[{index + 1}/{total}] 正在转录（{model}模型，请耐心等待）...")
            result = transcriber.transcribe(video_path)

            if not result.success:
                err = result.error or "转录失败"
                elapsed = fmt_time(time.time() - start_time)
                log(f"[{index + 1}/{total}] 转录失败: {err} (耗时: {elapsed})")
                if attempt == 0:
                    log(f"[{index + 1}/{total}] 5秒后重试...")
                    await asyncio.sleep(5)
                    continue
                return {"success": False, "title": url_title, "raw_line": raw_line, "error": err}

            # 简繁转换
            text = result.text
            try:
                from opencc import OpenCC
                text = OpenCC('t2s').convert(text)
            except Exception:
                pass

            elapsed = fmt_time(time.time() - start_time)
            log(f"[{index + 1}/{total}] 完成! 耗时: {elapsed}")
            print(f"[DONE:success]", flush=True)
            return {
                "success": True,
                "content": text,
                "title": title,
                "raw_line": raw_line,
                "date": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }

        except Exception as e:
            elapsed = fmt_time(time.time() - start_time)
            err = str(e) if str(e) else type(e).__name__
            log(f"[{index + 1}/{total}] 异常: {err} (耗时: {elapsed})")
            if attempt == 0:
                log(f"[{index + 1}/{total}] 5秒后重试...")
                await asyncio.sleep(5)
                continue
            print(f"[DONE:failed]", flush=True)
            return {"success": False, "title": url_title, "raw_line": raw_line, "error": err}

        finally:
            if video_path and os.path.exists(video_path):
                try:
                    os.remove(video_path)
                    os.rmdir(os.path.dirname(video_path))
                except:
                    pass

    return {"success": False, "title": url_title, "raw_line": raw_line, "error": "重试后仍失败"}


async def process_batch(urls: List[tuple], model: str, concurrent: int):
    """批量处理视频，结果保存到Excel"""
    total_start = time.time()

    log(f"共找到 {len(urls)} 个视频链接")
    log(f"使用模型: {model}")
    log(f"并发数: {concurrent}")
    print("=" * 60, flush=True)

    log("正在初始化浏览器...")
    scraper = VideoScraperClient(headless=True)
    await scraper.initialize()
    log("浏览器初始化完成")

    log(f"正在加载Whisper {model} 模型（首次需要1-3分钟）...")
    transcriber = WhisperTranscriber(model_name=model, device="cpu")
    transcriber.initialize()
    log("模型加载完成，开始提取")
    print("=" * 60, flush=True)

    try:
        semaphore = asyncio.Semaphore(concurrent)

        async def process_with_semaphore(url_info, index):
            async with semaphore:
                url, url_title, raw_line = url_info
                return await extract_single_video(url, url_title, raw_line, model, index, len(urls), scraper, transcriber)

        tasks = [process_with_semaphore(url_info, i) for i, url_info in enumerate(urls)]
        results = await asyncio.gather(*tasks)

        # 分类成功/失败
        success_rows = []
        failed_rows = []
        for r in results:
            if r and r.get("success"):
                success_rows.append({
                    "文案内容": r["content"],
                    "标题": r["title"],
                    "提取日期": r["date"]
                })
            else:
                raw = r.get("raw_line", r.get("title", "未知")) if r else "未知"
                err = r.get("error", "未知错误") if r else "未知错误"
                failed_rows.append({"原始行内容": raw, "失败原因": err, "失败日期": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})

        # 保存成功Excel
        if success_rows:
            import pandas as pd
            output_dir = os.path.join(os.path.dirname(__file__), "input", "提取的视频文案")
            os.makedirs(output_dir, exist_ok=True)
            excel_path = os.path.join(output_dir, f"提取结果_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx")
            df = pd.DataFrame(success_rows)
            df.to_excel(excel_path, index=False)
            log(f"Excel已保存: {excel_path}")

        # 保存失败Excel
        if failed_rows:
            import pandas as pd
            output_dir = os.path.join(os.path.dirname(__file__), "input", "提取的视频文案")
            os.makedirs(output_dir, exist_ok=True)
            fail_path = os.path.join(output_dir, f"提取失败链接_{datetime.now().strftime('%Y%m%d_%H%M%S')}.xlsx")
            df_fail = pd.DataFrame(failed_rows)
            df_fail.to_excel(fail_path, index=False)
            log(f"失败Excel已保存: {fail_path}")

        total_elapsed = fmt_time(time.time() - total_start)
        print("\n" + "=" * 60, flush=True)
        log(f"全部完成! 成功: {len(success_rows)}/{len(urls)}  失败: {len(failed_rows)}/{len(urls)}  总耗时: {total_elapsed}")

        if failed_rows:
            log("失败列表（可重新提取）:")
            for r in failed_rows:
                print(f"  - {r['原始行内容']}（原因：{r['失败原因']}）", flush=True)

        print("=" * 60, flush=True)

    finally:
        await scraper.close()
        transcriber.close()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("用法: python extract_batch.py <文件路径> [模型名称] [并发数]")
        print("示例: python extract_batch.py urls.txt medium 2")
        sys.exit(1)

    file_path = sys.argv[1]
    model = sys.argv[2] if len(sys.argv) > 2 else "medium"
    concurrent = int(sys.argv[3]) if len(sys.argv) > 3 else 2

    if not os.path.exists(file_path):
        log(f"文件不存在: {file_path}")
        sys.exit(1)

    log(f"读取文件: {file_path}")
    urls = extract_urls_from_file(file_path)

    if not urls:
        log("未找到有效的视频链接")
        sys.exit(1)

    asyncio.run(process_batch(urls, model, concurrent))
