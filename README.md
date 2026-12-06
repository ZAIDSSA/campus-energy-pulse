# نبض الحرم | Campus Energy Pulse

**زايد عبد الرحمن الدوسري**

أكاديمية سدايا: [@SDAIAAcademy](https://github.com/SDAIAAcademy) · #SDAIAAcademy

خط بيانات لمتابعة استهلاك الكهرباء في ثلاثة مبانٍ افتراضية. يجمع قراءات كل 15 دقيقة ويعرض استهلاك كل مبنى، والفترات المرتفعة، ونسبة اكتمال القراءات.

المشروع يستخدم **PySpark وDelta Lake**، مع بيانات مولّدة ببايثون تغطي سبعة أيام.

## كيف يشتغل

تُحفظ الرسائل الخام في Bronze، ثم تُفحص القراءات وتُعالج التكرارات والتصحيحات في Silver. بعدها تُحسب المؤشرات اليومية في Gold. القراءات الخاطئة تُحفظ مع سبب رفضها، والقراءة المتأخرة تُضاف إلى يومها الأصلي.

يوجد أيضًا جدول ميزات يعتمد على البيانات المتاحة وقت التنبؤ، بحيث لا تغيّر التصحيحات اللاحقة ميزات الماضي.

## التشغيل

[افتح المشروع في Colab](https://colab.research.google.com/github/ZAIDSSA/campus-energy-pulse/blob/main/Campus_Energy_Pulse.ipynb)، اختر CPU وPython 3.12، ثم اضغط **Run all**.

للتشغيل على Linux، تحتاج Python 3.12 وJava 17:

```sh
git clone https://github.com/ZAIDSSA/campus-energy-pulse.git
cd campus-energy-pulse
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python scripts/run_project.py --run-dir runs/first --output artifacts/first
```

اضبط `JAVA_HOME` على Java 17، واستخدم مجلد تشغيل جديدًا لكل تجربة كاملة. النتائج تُحفظ في `artifacts/first`.

## النتائج

آخر تشغيل أنتج **1,920 قراءة صالحة، و21 صفًا للمؤشرات اليومية، و42 صفًا للميزات**. الرسم يوضح الفرق بين يوم مفقود القراءات ويوم سُجّل فيه استهلاك صفري.

![استهلاك المباني ونسبة اكتمال القراءات](evidence/campus_energy_results.png)

[الدفتر المنفذ](evidence/Campus_Energy_Pulse_Executed.ipynb) · [ملخص التشغيل](evidence/run_summary.json) · [شرح المعمارية](docs/architecture.md) · [قاموس البيانات](docs/data_dictionary.md)

المشروع مبني على تحدي نبض الحرم ضمن دورة **Modern Data Engineering for AI Systems — SDA-DSC-214**، من إعداد **Meaad Al-Marri**.
