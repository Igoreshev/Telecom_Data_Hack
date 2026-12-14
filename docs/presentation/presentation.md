---
marp: true
theme: default
size: 16:9
paginate: true
title: Telecom Data Hack
style: |
  section {
    font-family: "Helvetica Neue", Arial, sans-serif;
    color: #16283a;
    background: #f7f9fc;
    display: block;
    padding: 66px 86px;
    font-size: 24px;
    line-height: 1.4;
  }
  section::after { color: #566a80; font-size: 16px; }
  h1, h2, h3 { margin: 0; color: #112941; line-height: 1.12; }
  h2 { font-size: 48px; letter-spacing: -0.035em; }
  h3 { font-size: 30px; }
  p { margin: 15px 0; }
  a { color: #15509b; text-underline-offset: 4px; }
  code { color: inherit; background: transparent; font-size: .88em; padding: 0; }
  table { display: table; width: 100%; margin-top: 37px; border-collapse: collapse; font-size: 24px; }
  table tr, table tr:nth-child(2n) { background: transparent; border: 0; }
  table th, table td { padding: 14px 20px; border: 0; }
  table th { text-align: left; background: transparent; color: #496079; font-size: 20px; }
  table td:first-child, table th:first-child { padding-left: 0; }
  table td:last-child, table th:last-child { padding-right: 0; }
  .lead { max-width: 930px; color: #496079; margin: 15px 0 0; }
  .foot { position: absolute; bottom: 34px; left: 86px; color: #4a627c; font-size: 17px; }
  .foot a { color: inherit; }
  section.cover { background: #102941; color: #e4edf7; padding-top: 160px; }
  section.cover h1 { font-size: 90px; letter-spacing: -0.045em; color: white; margin: 27px 0 18px; }
  section.cover .lead { color: #e4edf7; max-width: 760px; font-size: 33px; }
  section.cover .date { color: #adc4df; font-size: 21px; margin-top: 70px; }
  .flow { display: grid; grid-template-columns: 1fr 40px 1.05fr 40px 1.18fr 40px 1.05fr; align-items: stretch; margin-top: 55px; }
  .stage { padding: 0 0 0 12px; }
  .stage:first-child { padding-left: 0; }
  .stage b { display: block; color: #163f70; font-size: 27px; }
  .stage span { display: block; margin-top: 8px; font-size: 20px; }
  .arrow { text-align: center; color: #456b96; font-size: 25px; }
  .branch { margin: 35px 0 0; color: #496079; font-size: 21px; }
  .example { margin-top: 33px; }
  .example p { margin: 6px 0; }
  .example strong { color: #164b8e; }
  .view-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 65px; margin-top: 54px; }
  .view-item p { margin: 10px 0; }
  .view-count { font-size: 62px; line-height: 1.08; color: #1658aa; font-weight: 700; letter-spacing: -.035em; }
  .view-item .view-code { font-size: 21px; }
  .finding { display: grid; grid-template-columns: 270px 1fr; align-items: center; gap: 32px; margin-top: 55px; }
  .finding-value { color: #1658aa; font-size: 116px; font-weight: 700; line-height: 1; letter-spacing: -.065em; }
  .finding-label { font-size: 28px; font-weight: 600; }
  .share { width: 100%; max-width: 550px; height: 15px; margin-top: 17px; background: #d7e3f2; }
  .share span { display: block; width: 25%; height: 100%; background: #2065b9; }
  section.result table td:first-child { width: 33%; font-weight: 600; }
  .support { max-width: 930px; margin-top: 27px; color: #496079; font-size: 22px; }
  .view-item .view-use { margin-top: 22px; max-width: 420px; color: #496079; font-size: 22px; }
  .context { max-width: 930px; margin-top: 38px; font-size: 30px; }
  .context p { margin: 0 0 23px; }
  .context strong { color: #1658aa; }
  .detail-list { max-width: 930px; margin-top: 38px; }
  .detail-list p { margin: 0 0 24px; }
  .detail-list b { color: #1658aa; }
---

<!-- _class: cover -->
<!-- _paginate: false -->

# Telecom Data Hack

<p class="lead">Подготовка данных мобильной сети к анализу</p>

<p class="date">Декабрь 2026 года</p>

<!--
0:25. Измерения сети, события и справочник вышек приходят в отдельных файлах. Чтобы выяснить, где и когда чаще встречался признак перегрузки, связываем данные, проверяем их и собираем две витрины в PostgreSQL.
-->

---

## Зачем понадобился пайплайн

<div class="context">
  <p>Чтобы узнать, в каких регионах чаще встречается перегрузка, нужно связать измерения сети со справочником вышек. Отдельно приходят события, которые можно посмотреть за тот же период.</p>
  <p>Дубликаты и некорректные значения могут исказить сводку. Поэтому пайплайн <strong>проверяет записи до расчёта показателей</strong>, а отклонённые строки сохраняет с причиной.</p>
</div>

<!--
0:25. Пример вопроса для аналитика: в каком регионе и для какой технологии чаще встречался признак перегрузки, и на каких вышках стоит посмотреть почасовые измерения?
-->

---

## Какие данные загрузили

<p class="lead">Дополнительный CSV имитирует следующую партию измерений</p>

| Источник | Файлы | Записей в Raw |
|---|---|---:|
| Измерения KPI | Основной CSV + дополнительный CSV | 3 605 + 52 |
| События сети | JSON | 1 106 |
| Справочник вышек | CSV | 500 |

<p class="support">В измерениях есть время и показатели сети. По идентификатору вышки добавляем её регион и технологию связи. События можно сопоставить с измерениями по вышке и часу.</p>

<!--
0:45. Справочник связывает идентификатор вышки с её регионом, городом и технологией связи. Дополнительная партия содержит примеры проблемных записей. В тесте основной и дополнительный файлы дали в сумме 3 657 строк KPI в Raw. Вопрос о пороге 10 000 KPI остаётся открытым, см. эскиз.
-->

---

## Один запуск в Airflow

<p class="lead">Общий DAG <code>telecom_full_pipeline_dag</code></p>

<div class="flow" aria-label="CSV и JSON поступают в Raw, затем в Silver и Gold">
  <div class="stage"><b>Файлы</b><span>CSV и JSON</span></div>
  <div class="arrow" aria-hidden="true">→</div>
  <div class="stage"><b>Raw</b><span>Загрузка в PostgreSQL</span></div>
  <div class="arrow" aria-hidden="true">→</div>
  <div class="stage"><b>Silver</b><span>Очистка и проверки</span></div>
  <div class="arrow" aria-hidden="true">→</div>
  <div class="stage"><b>Gold</b><span>Две витрины для SQL</span></div>
</div>
<p class="branch">Silver сохраняет отклонённые записи и причины в <b>Quarantine</b>.</p>

<p class="support">Raw хранит загруженные записи. В Gold попадают данные из Silver, поэтому для аналитики можно сразу работать с готовыми таблицами в PostgreSQL.</p>

<p class="foot"><a href="https://github.com/Igoreshev/Telecom_Data_Hack/pull/12">Общий DAG в репозитории команды</a></p>

<!--
0:55. Открыть граф общего DAG в Airflow. Raw загружает файлы, Silver отправляет проблемные строки в карантин и записывает результаты проверок, Gold пересобирает витрины. Перед записью подтвердить запуск общего DAG на актуальном main, цифры в отчёте получены при проверке отдельных DAG.
-->

---

## Какие записи попали в карантин

| Данные | Raw | Silver | Quarantine |
|---|---:|---:|---:|
| Измерения KPI | 3 657 | 3 605 | **52** |
| События | 1 106 | 1 100 | **6** |

<div class="example">
  <p><strong>Вышка № 5, 28 января 2025 года, 23:00</strong></p>
  <p>Silver отклонил измерение с задержкой <code>−25</code> и сохранил причину <code>INVALID_KPI_RANGE</code>.</p>
</div>

<p class="support">В карантине можно посмотреть исходную строку и понять, почему её отклонили. После очистки в Silver не осталось измерений с отрицательной задержкой.</p>

<!--
0:55. Открыть запись в quarantine.network_kpi и показать, что после очистки в Silver ноль строк с отрицательной задержкой.
-->

---

## Как проверяем свежесть измерений

<p class="lead">В историческом наборе точкой отсчёта служит самое позднее измерение в Silver.</p>

<div class="detail-list">
  <p><b>По каждой вышке</b> берём время её последнего измерения.</p>
  <p><b>Сравниваем с набором</b> и считаем вышки, у которых данные отстают больше чем на 24 часа.</p>
  <p><b>Сохраняем результат</b> в таблице <code>quarantine.dq_checks_results</code>.</p>
</div>

<!--
0:25. Проверка охватывает вышки с измерениями в Silver. Это текущая реализация в main из PR № 13, https://github.com/Igoreshev/Telecom_Data_Hack/pull/13. В отчёте описан более ранний вариант с фиксированной датой.
-->

---

## Две витрины Gold

<p class="lead">Обе витрины строятся из проверенных данных Silver</p>

<div class="view-grid">
  <div class="view-item">
    <h3>Вышка за час</h3>
    <p class="view-code"><code>gold.tower_hour</code></p>
    <p class="view-count">3 605</p>
    <p>строк в тестовом запуске</p>
    <p class="view-use">Можно посмотреть задержку, скорость и признаки перегрузки конкретной вышки по часам.</p>
  </div>
  <div class="view-item">
    <h3>Регион и технология за день</h3>
    <p class="view-code"><code>gold.region_technology_day</code></p>
    <p class="view-count">155</p>
    <p>строк в тестовом запуске</p>
    <p class="view-use">Можно сравнить дневные показатели между регионами и технологиями связи.</p>
  </div>
</div>

<!--
0:55. Почасовая витрина отвечает на вопрос, что происходило на конкретной вышке. Дневная позволяет сравнить региональные показатели по 4G и 5G. Строки в таблицах имеют разную детализацию, при этом обе витрины в отчёте учли 3 605 измерений и 1 100 событий.
-->

---

## Признак перегрузки в Msk

<p class="lead">Дневная витрина Gold, 5G, 14 января 2025 года</p>

<div class="finding">
  <div class="finding-value">25%</div>
  <div>
    <div class="finding-label">6 из 24 измерений за день</div>
    <div class="share" aria-hidden="true"><span></span></div>
  </div>
</div>

<p class="support">Этот запрос показывает, на какой день стоит посмотреть подробнее. Затем в почасовой витрине можно найти вышку и часы с признаком перегрузки.</p>

<p class="foot">Учебные данные. <a href="https://github.com/Igoreshev/Telecom_Data_Hack/blob/465be94b7161587e6160611c6c7f3e55ed46f079/docs/testing_report.md">Пример SQL-анализа в отчёте команды</a></p>

<!--
0:55. Выполнить запрос по дневной витрине из эскиза или sql/validation_checks.sql. Показать числитель и знаменатель, затем при необходимости перейти в почасовую витрину и отфильтровать измерения по региону, технологии и дате.
-->

---

<!-- _class: result -->

## Что подтвердили тесты

| Что проверили | Результат |
|---|---|
| Обработка ошибок | 52 измерения и 6 событий попали в карантин |
| Сверка Silver и Gold | В обеих витринах учтены 3 605 измерений и 1 100 событий |
| Повторный запуск | Контрольные суммы обеих витрин совпали |

<p class="support">При повторной обработке тех же файлов проверили и количество строк, и содержимое. Одинаковое количество строк само по себе ещё не гарантирует, что значения внутри совпадают.</p>

<!--
0:45. Контрольные суммы сравнили, чтобы проверить содержимое витрин после повтора. Одинаковое число строк само по себе этого не гарантирует. Результаты на слайде взяты из отчёта команды. В репозитории есть код, инструкция запуска, отчёт и запросы.
-->
