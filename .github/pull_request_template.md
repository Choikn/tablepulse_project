## 변경 내용

- 무엇을 구현하거나 수정했는지

## 관련 Issue

- Linear: TRE-XX
- GitHub: #XX

## 변경 범위

- [ ] Backend
- [ ] Generator
- [ ] Contract
- [ ] Data Platform / Infra
- [ ] Docs

## 검증

- [ ] 로컬 실행 확인
- [ ] 관련 테스트 확인
- [ ] 기존 기능 영향 확인

## Technical Contract 변경

- [ ] 없음
- [ ] 있음 — 관련 GitHub technical docs를 같은 PR에서 갱신함

Data Processing 변경 시 우선 확인:

```text
docs/data-processing/01-event-bronze.md
docs/data-processing/02-bronze-to-silver.md
docs/data-processing/03-reference-and-gold.md
docs/data-processing/04-realtime-processing.md
docs/data-processing/05-decision-serving.md
```

Storage/Partition/Key 변경 시 `docs/data-platform-storage-layout.md`도 확인한다.

## 리뷰 포인트

- 특별히 확인이 필요한 부분
