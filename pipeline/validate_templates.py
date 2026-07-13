#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
템플릿 콘텐츠 검증 스크립트 — goal_templates.json / quest_templates.json / quiz_bank.json

검증 항목:
 1. 3파일 모두 json.load 파싱 통과
 2. ID 유니크 (goal templateId, quest questTemplateId, quiz quiz_id)
 3. goal_templates의 questTemplateIds가 quest_templates에 실존
 4. 시연 시나리오 서브퀘스트 8종 전부 존재
 5. (부가) goal 필수 필드 15종 / quest 필수 필드 8종 존재 (제품 요구 정의 기준,
    docs/DATA_DICTIONARY.md 참고)
 6. (부가) quiz 25문항, ETF O/X 최소 3개, choices에 answer 포함

실패 시 non-zero exit code로 종료한다.
"""
import json
import os
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
INPUT_DIR = Path(os.environ.get("INPUTS_DIR", REPO_ROOT / "inputs")) / "templates"

GOAL_FILE = os.path.join(INPUT_DIR, "goal_templates.json")
QUEST_FILE = os.path.join(INPUT_DIR, "quest_templates.json")
QUIZ_FILE = os.path.join(INPUT_DIR, "quiz_bank.json")

REQUIRED_SUBQUESTS = [
    "QUEST-SUB-MEAL-15K",       # 오늘 밥값 15,000원 이하
    "QUEST-SUB-CLOTHES-30K",    # 이번달 의류 30,000원 이내
    "QUEST-SUB-TOTAL-20K",      # 오늘 총지출 20,000원 이하
    "QUEST-SUB-TRANSIT-ONLY",   # 이번달 교통 대중교통만
    "QUEST-SUB-STOCK-ACCOUNT",  # 주식계좌 개설
    "QUEST-SUB-ETF-QUIZ",       # ETF 개념 O·X 퀴즈
    "QUEST-SUB-SAVE-50K",       # 이번 주 절약분 50,000원 저축
    "QUEST-SUB-QUIZ-STREAK7",   # 7일 연속 퀴즈
]

# GoalTemplate 필수 필드 15종 (제품 요구 정의의 목표 템플릿 필수 필드)
GOAL_REQUIRED_FIELDS = [
    "templateId", "version", "active", "domain", "goalType", "metricKey", "unit",
    "baselinePolicy", "safeBounds", "minimumData", "allowedDurations", "evidenceSource",
    "difficultyPolicy", "questTemplateIds", "bossTemplateIds",
]

# 퀘스트 필수 정보(스키마 매핑)
QUEST_REQUIRED_FIELDS = [
    "title", "description", "category", "currentValueDefinition", "targetValueDefinition",
    "evidenceSource", "durationDays", "reward",
]

QUIZ_REQUIRED_FIELDS = ["quiz_id", "category", "question", "choices", "answer", "explanation"]

ALLOWED_EVIDENCE = {"mydata_sync", "app_event", "quiz"}
ALLOWED_GOAL_TYPES = {"증가형", "감소형", "범위유지형", "행동형"}
ALLOWED_DOMAINS = {"소비", "저축", "투자", "학습"}

errors = []
warnings = []


def fail(msg):
    errors.append(msg)


def warn(msg):
    warnings.append(msg)


def load_json(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        fail(f"[파싱 실패] {path}: {e}")
        return None


def main():
    print("=" * 70)
    print("FinMate3 v3 템플릿 검증 시작")
    print("=" * 70)

    # 1. 파싱
    goals = load_json(GOAL_FILE)
    quests = load_json(QUEST_FILE)
    quizzes = load_json(QUIZ_FILE)

    if goals is None or quests is None or quizzes is None:
        print("\n치명적 오류로 이후 검증을 중단합니다.")
        report(errors, warnings)
        sys.exit(1)

    print(f"파싱 성공: goal_templates={len(goals)}건, quest_templates={len(quests)}건, "
          f"quiz_bank={len(quizzes)}건")

    # 개수 범위
    if not (10 <= len(goals) <= 14):
        fail(f"goal_templates 개수가 10~14 범위를 벗어남: {len(goals)}")
    if not (25 <= len(quests) <= 35):
        fail(f"quest_templates 개수가 25~35 범위를 벗어남: {len(quests)}")
    if len(quizzes) != 25:
        fail(f"quiz_bank 개수가 25가 아님: {len(quizzes)}")

    # 2. ID 유니크
    goal_ids = [g.get("templateId") for g in goals]
    quest_ids = [q.get("questTemplateId") for q in quests]
    quiz_ids = [z.get("quiz_id") for z in quizzes]

    def check_unique(ids, label):
        seen = set()
        dup = set()
        for i in ids:
            if i in seen:
                dup.add(i)
            seen.add(i)
        if dup:
            fail(f"{label} ID 중복: {sorted(dup)}")
        if any(i is None for i in ids):
            fail(f"{label} 중 ID 누락 항목 존재")

    check_unique(goal_ids, "goal_templates.templateId")
    check_unique(quest_ids, "quest_templates.questTemplateId")
    check_unique(quiz_ids, "quiz_bank.quiz_id")

    quest_id_set = set(quest_ids)

    # 3. goal -> quest 참조 무결성
    for g in goals:
        tid = g.get("templateId", "?")
        for qid in g.get("questTemplateIds", []):
            if qid not in quest_id_set:
                fail(f"{tid}.questTemplateIds가 존재하지 않는 quest를 참조함: {qid}")

    # 4. 필수 서브퀘 8종
    missing_sub = [rid for rid in REQUIRED_SUBQUESTS if rid not in quest_id_set]
    if missing_sub:
        fail(f"시연 시나리오 필수 서브퀘 누락: {missing_sub}")
    else:
        print(f"필수 서브퀘 8종 확인 완료: {REQUIRED_SUBQUESTS}")

    # 5. goal 필드 15종
    for g in goals:
        tid = g.get("templateId", "?")
        missing = [f for f in GOAL_REQUIRED_FIELDS if f not in g]
        if missing:
            fail(f"{tid} goal 필수 필드 누락: {missing}")
        if g.get("domain") not in ALLOWED_DOMAINS:
            fail(f"{tid} domain 값 비허용: {g.get('domain')}")
        if g.get("goalType") not in ALLOWED_GOAL_TYPES:
            fail(f"{tid} goalType 값 비허용: {g.get('goalType')}")
        if g.get("evidenceSource") not in ALLOWED_EVIDENCE:
            fail(f"{tid} evidenceSource 값 비허용: {g.get('evidenceSource')}")
        if not g.get("bossTemplateIds") or len(g.get("bossTemplateIds", [])) != 3:
            fail(f"{tid} bossTemplateIds는 1·2·3단계 3개여야 함: {g.get('bossTemplateIds')}")
        if not g.get("bossSet") or len(g.get("bossSet", [])) != 3:
            fail(f"{tid} bossSet(보스 서사)은 3단계여야 함")

    # 6. quest 필드 8종 + evidence/reward/source 체크
    for qd in quests:
        qid = qd.get("questTemplateId", "?")
        missing = [f for f in QUEST_REQUIRED_FIELDS if f not in qd]
        if missing:
            fail(f"{qid} quest 필수 필드 누락: {missing}")
        if qd.get("evidenceSource") not in ALLOWED_EVIDENCE:
            fail(f"{qid} evidenceSource 값 비허용: {qd.get('evidenceSource')}")
        reward = qd.get("reward", {})
        if not isinstance(reward, dict) or "xp" not in reward or "point" not in reward:
            fail(f"{qid} reward에 xp/point 누락: {reward}")
        allowed_sources = qd.get("allowedSources", [])
        if not set(allowed_sources).issubset({"ai_recommend", "build_follow"}) or not allowed_sources:
            fail(f"{qid} allowedSources 값 비허용: {allowed_sources}")
        if "build_follow" in allowed_sources and not qd.get("buildFollowEligible"):
            fail(f"{qid} allowedSources에 build_follow가 있는데 buildFollowEligible 플래그 불일치")

    # 7. quiz 필드 + ETF OX 최소 3개 + answer in choices
    ox_etf_count = 0
    for z in quizzes:
        qid = z.get("quiz_id", "?")
        missing = [f for f in QUIZ_REQUIRED_FIELDS if f not in z]
        if missing:
            fail(f"{qid} quiz 필수 필드 누락: {missing}")
            continue
        if z["answer"] not in z["choices"]:
            fail(f"{qid} answer가 choices 안에 없음: {z['answer']} not in {z['choices']}")
        if z.get("category") == "ETF" and set(z.get("choices", [])) == {"O", "X"}:
            ox_etf_count += 1
    if ox_etf_count < 3:
        fail(f"ETF O/X 문항이 3개 미만: {ox_etf_count}")
    else:
        print(f"ETF O/X 문항 {ox_etf_count}개 확인 완료 (최소 3개 요건 충족)")

    report(errors, warnings)
    if errors:
        sys.exit(1)
    sys.exit(0)


def report(errors, warnings):
    print("\n" + "=" * 70)
    if warnings:
        print(f"경고 {len(warnings)}건:")
        for w in warnings:
            print(f"  - {w}")
    if errors:
        print(f"실패 {len(errors)}건:")
        for e in errors:
            print(f"  - {e}")
        print("\n검증 결과: FAIL")
    else:
        print("검증 결과: PASS (오류 없음)")
    print("=" * 70)


if __name__ == "__main__":
    main()
