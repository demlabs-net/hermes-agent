---
title: "Calendar — Calendar and scheduling through the SLC knowledge base"
sidebar_label: "Calendar"
description: "Calendar and scheduling through the SLC knowledge base"
---

<!-- This page is auto-generated from the skill's SKILL.md by apps/docs/scripts/generate-skill-docs.py. Edit the source SKILL.md, not this page. -->

# Calendar

Calendar and scheduling through the SLC knowledge base.

## Skill metadata

| | |
|---|---|
| Source | Bundled (installed by default) |
| Path | `skills/calendar` |
| Version | `1.0.0` |
| Author | DemLabs |
| License | MIT |
| Platforms | linux |
| Tags | `calendar`, `scheduling`, `reminders`, `tasks`, `follow-up` |

## Reference: full SKILL.md

:::info
The following is the complete skill definition that Hermes loads when this skill is triggered. This is what the agent sees as instructions when the skill is active.
:::

# Calendar Skill (через SLC MCP)

## Когда использовать
Когда нужно запланировать контакт с клиентом, создать напоминание или посмотреть расписание.

## Архитектура
Календарь хранится в SLC как:
- **Напоминания** (`add_reminder`) — одноразовые события «позвонить в 10:00»
- **Задачи** (`create_task`) — отслеживаемые действия «демо для Иванова»
- **Документы** — профили клиентов с историей контактов

Все агенты имеют доступ через MCP.

## Инструменты

### Создать напоминание
```
add_reminder(
  content="Позвонить Иванову (ООО Рога), интересуется AI-агентами",
  remind_at="tomorrow at 10:00"
)
```

### Посмотреть напоминания
```
list_reminders(status="pending")
```

### Создать задачу
```
create_task(
  name="Звонок Иванову",
  description="Перезвонить, обсуждали AI-агентов, заинтересован"
)
```

### Список задач
```
list_tasks(status="active")
```

## Правила планирования

### После контакта:
1. Зафиксировать результат в профиле клиента (SLC document)
2. Запланировать следующий шаг:
   - Клиент попросил перезвонить → `add_reminder` на указанное время
   - Клиент заинтересован но занят → предложить время, создать `add_reminder`
   - Клиент не ответил → `add_reminder` через 2 дня
   - Клиент отказался → `add_reminder` через 30 дней (на будущее)

### Формат напоминаний:
- Кратко: «Позвонить [Имя] [Компания] — [причин��]»
- Время: конкретное или относительное («tomorrow at 10:00», «через 2 дня»)

## Доступ для всего роя
- **Manager** — видит все напоминания и задачи, может перераспределять
- **KB Organizer** — обновляет профили клиентов при изменении статуса
- **Contactor** — создаёт и выполняет напоминания
- **Analyst** — анализирует метрики по календарю (среднее время между контактами)
