# Практика 1 по шаблонам интеграции на RabbitMQ и Python.

| Папка | Задача | Шаблон |
|---|---|---|
| [task1-point-to-point](task1-point-to-point/) | Заявки на ремонт скважин: каждая заявка уходит ровно одной бригаде | Point-to-Point Channel (конкурирующие потребители) |
| [task2-publish-subscribe](task2-publish-subscribe/) | Цена на баррель: каждый отдел получает свою копию | Publish-Subscribe Channel (fanout-обменник) |

В каждой папке свой `docker-compose.yml` с RabbitMQ и приложениями и свой README
с обоснованием шаблона и инструкцией по запуску.

```bash
cd task1-point-to-point
docker compose up -d --build
```

Задания используют одни и те же порты (5672, 15672),
поэтому запускать их нужно по очереди.
