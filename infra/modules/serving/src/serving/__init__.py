"""점주 UI 서빙 로직.

boto3 호출부(``clients`` / handler)는 얇게, 계산·파싱(``decision`` / ``dynamo`` /
``router``)은 AWS 없이 단위 테스트한다.
"""
