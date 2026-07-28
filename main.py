import os
import json
import zipfile
import io
import asyncio
from datetime import datetime
from pathlib import Path
from typing import List, Dict, Optional
from collections import Counter

import httpx
import pytz
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
import uvicorn

app = FastAPI(title="File Analyzer Service")

# Монтируем статические файлы
app.mount("/static", StaticFiles(directory="static"), name="static")

# Шаблоны
templates = Jinja2Templates(directory="templates")

# Конфигурация
API_BASE_URL = "http://91.199.149.128:18001"
DOWNLOAD_DIR = Path("downloads")
DOWNLOAD_DIR.mkdir(exist_ok=True)

# Файл для хранения метаданных
METADATA_FILE = DOWNLOAD_DIR / "metadata.json"


# Клиент для API с повторными попытками
class APIClient:
    def __init__(self, base_url: str, candidate_id: Optional[str] = None):
        self.base_url = base_url
        self.client = httpx.AsyncClient(timeout=30.0)

    async def close(self):
        await self.client.aclose()

    async def get_file_names(self) -> List[str]:
        """Получить список имен файлов для скачивания"""
        response = await self.client.get(
            f"{self.base_url}/api/files/names"
        )

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 5))
            print(f"Rate limit exceeded. Waiting {retry_after} seconds...")
            await asyncio.sleep(retry_after)
            return await self.get_file_names()

        if response.status_code == 403:
            # Получаем время до разблокировки из заголовка или тела ответа
            retry_after = response.headers.get("Retry-After", "1800")
            error_detail = "Доступ заблокирован"
            try:
                error_data = response.json()
                if "detail" in error_data:
                    error_detail = error_data["detail"]
            except:
                pass

            raise Exception(f"{error_detail}. Разблокировка через {retry_after} секунд")

        response.raise_for_status()

        data = response.json()
        return data.get("file_names", [])

    async def download_files(self, file_names: List[str]) -> bytes:
        """Скачать файлы в виде ZIP архива"""
        response = await self.client.post(
            f"{self.base_url}/api/files/download",
            json={"file_names": file_names}
        )

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 5))
            print(f"Rate limit exceeded. Waiting {retry_after} seconds...")
            await asyncio.sleep(retry_after)
            return await self.download_files(file_names)

        if response.status_code == 403:
            retry_after = response.headers.get("Retry-After", "1800")
            error_detail = "Доступ заблокирован"
            try:
                error_data = response.json()
                if "detail" in error_data:
                    error_detail = error_data["detail"]
            except:
                pass

            raise Exception(f"{error_detail}. Разблокировка через {retry_after} секунд")

        if response.status_code == 422:
            error_detail = "Неверный формат данных"
            try:
                error_data = response.json()
                if "detail" in error_data:
                    error_detail = error_data["detail"]
            except:
                pass
            raise Exception(f"Ошибка 422: {error_detail}")

        response.raise_for_status()
        return response.content

    async def mark_downloaded(self, file_names: List[str]):
        """Отметить файлы как скачанные"""
        response = await self.client.post(
            f"{self.base_url}/api/files/downloaded",
            json={"file_names": file_names}
        )

        if response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 5))
            print(f"Rate limit exceeded. Waiting {retry_after} seconds...")
            await asyncio.sleep(retry_after)
            return await self.mark_downloaded(file_names)

        if response.status_code == 403:
            retry_after = response.headers.get("Retry-After", "1800")
            error_detail = "Доступ заблокирован"
            try:
                error_data = response.json()
                if "detail" in error_data:
                    error_detail = error_data["detail"]
            except:
                pass

            raise Exception(f"{error_detail}. Разблокировка через {retry_after} секунд")

        response.raise_for_status()


# Управление метаданными
def load_metadata() -> Dict:
    """Загрузить метаданные о скачанных файлах"""
    if METADATA_FILE.exists():
        with open(METADATA_FILE, 'r') as f:
            return json.load(f)
    return {"files": {}}


def save_metadata(metadata: Dict):
    """Сохранить метаданные"""
    with open(METADATA_FILE, 'w') as f:
        json.dump(metadata, f, indent=2)


def get_nsk_time() -> str:
    """Получить текущее время в Новосибирске"""
    nsk_tz = pytz.timezone('Asia/Novosibirsk')
    return datetime.now(nsk_tz).strftime("%Y-%m-%d %H:%M:%S %Z")


# API эндпоинты
@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    """Главная страница"""
    return templates.TemplateResponse("index.html", {"request": request})


@app.post("/api/start-download")
async def start_download():
    """Запустить процесс скачивания"""
    client = None
    try:
        client = APIClient(API_BASE_URL)
        metadata = load_metadata()
        start_time = get_nsk_time()

        downloaded_count = 0
        total_names_received = 0
        errors = []

        while True:
            try:
                # Получаем имена файлов
                file_names = await client.get_file_names()

                if not file_names:  # Пустой список - все скачано
                    break

                total_names_received += len(file_names)
                print(f"Получено {len(file_names)} файлов для скачивания")

                # Скачиваем файлы батчами по 3
                for i in range(0, len(file_names), 3):
                    batch = file_names[i:i + 3]
                    print(f"Скачиваем батч: {batch}")

                    try:
                        # Скачиваем архив
                        zip_content = await client.download_files(batch)

                        # Распаковываем архив
                        with zipfile.ZipFile(io.BytesIO(zip_content)) as zip_file:
                            for file_name in zip_file.namelist():
                                if file_name.endswith('/'):  # Пропускаем директории
                                    continue

                                content = zip_file.read(file_name)
                                file_path = DOWNLOAD_DIR / file_name

                                # Сохраняем файл
                                with open(file_path, 'wb') as f:
                                    f.write(content)

                                # Обновляем метаданные
                                metadata["files"][file_name] = {
                                    "downloaded_at": get_nsk_time(),
                                    "size": len(content)
                                }
                                downloaded_count += 1
                                print(f"Скачан файл: {file_name}")

                        # Отмечаем как скачанные
                        await client.mark_downloaded(batch)

                        # Сохраняем метаданные после каждого успешного батча
                        save_metadata(metadata)

                        # Пауза между запросами
                        await asyncio.sleep(1)

                    except Exception as e:
                        error_msg = f"Ошибка при скачивании батча {batch}: {str(e)}"
                        print(error_msg)
                        errors.append(error_msg)

                        # Если это ошибка блокировки, прекращаем скачивание
                        if "заблокирован" in str(e).lower() or "403" in str(e):
                            save_metadata(metadata)  # Сохраняем что успели
                            if client:
                                await client.close()
                            return JSONResponse({
                                "success": False,
                                "error": str(e),
                                "partial_success": True,
                                "message": f"Скачивание прервано из-за блокировки. Успешно скачано файлов: {downloaded_count}",
                                "start_time": start_time,
                                "end_time": get_nsk_time(),
                                "downloaded_count": downloaded_count,
                                "total_names_received": total_names_received,
                                "errors": errors
                            })
                        continue  # Продолжаем с другими ошибками

            except Exception as e:
                error_msg = f"Ошибка при получении списка файлов: {str(e)}"
                print(error_msg)
                errors.append(error_msg)

                if "заблокирован" in str(e).lower() or "403" in str(e):
                    save_metadata(metadata)
                    if client:
                        await client.close()
                    return JSONResponse({
                        "success": False,
                        "error": str(e),
                        "partial_success": True,
                        "message": f"Скачивание прервано. Успешно скачано файлов: {downloaded_count}",
                        "start_time": start_time,
                        "end_time": get_nsk_time(),
                        "downloaded_count": downloaded_count,
                        "total_names_received": total_names_received,
                        "errors": errors
                    })
                break  # Прерываем цикл при критической ошибке

        save_metadata(metadata)
        if client:
            await client.close()

        return JSONResponse({
            "success": True,
            "message": f"Скачивание завершено. Скачано файлов: {downloaded_count}",
            "start_time": start_time,
            "end_time": get_nsk_time(),
            "downloaded_count": downloaded_count,
            "total_names_received": total_names_received,
            "errors": errors if errors else None
        })

    except Exception as e:
        import traceback
        error_details = traceback.format_exc()
        print(f"Критическая ошибка: {error_details}")

        # Сохраняем метаданные даже при ошибке
        try:
            metadata = load_metadata()
            save_metadata(metadata)
        except:
            pass

        if client:
            await client.close()

        return JSONResponse({
            "success": False,
            "error": str(e),
            "message": "Произошла ошибка при скачивании. Уже скачанные файлы сохранены."
        }, status_code=500)


@app.get("/api/files")
async def get_files(page: int = 1, per_page: int = 20):
    """Получить список скачанных файлов с пагинацией"""
    metadata = load_metadata()
    files = []

    for file_name, info in metadata["files"].items():
        files.append({
            "name": file_name,
            "downloaded_at": info["downloaded_at"],
            "size": info["size"]
        })

    # Сортировка по времени скачивания (новые сначала)
    files.sort(key=lambda x: x["downloaded_at"], reverse=True)

    # Пагинация
    total = len(files)
    total_pages = (total + per_page - 1) // per_page if total > 0 else 1
    start = (page - 1) * per_page
    end = start + per_page

    return JSONResponse({
        "files": files[start:end],
        "total": total,
        "page": page,
        "total_pages": total_pages
    })


@app.post("/api/calculate")
async def calculate(request: Request):
    """Произвести расчеты для выбранных файлов"""
    data = await request.json()
    file_names = data.get("file_names", [])

    if not file_names:
        return JSONResponse({"error": "Не выбраны файлы"}, status_code=400)

    # Общая статистика
    total_counter = Counter()
    file_stats = {}

    for file_name in file_names:
        file_path = DOWNLOAD_DIR / file_name
        if not file_path.exists():
            continue

        try:
            with open(file_path, 'r') as f:
                content = f.read().strip()

            # Статистика для файла
            file_counter = Counter(content)
            file_stats[file_name] = dict(file_counter)

            # Добавляем в общую статистику
            total_counter.update(content)
        except Exception as e:
            print(f"Ошибка при обработке файла {file_name}: {e}")
            continue

    return JSONResponse({
        "total_stats": dict(sorted(total_counter.items())),
        "file_stats": file_stats
    })


@app.get("/api/download-status")
async def get_download_status():
    """Получить статус скачивания"""
    metadata = load_metadata()
    return JSONResponse({
        "total_files": len(metadata["files"]),
        "files": metadata["files"]
    })


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)