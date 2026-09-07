"""TRE-29 5분 DQ·Reconciliation + Targeted Settlement 순수 로직.

boto3 호출부(``athena`` / ``flink_meta`` / ``ops_writer`` / ``settlement_pub``)는
얇게 유지하고, 판정·계산 로직(``windows`` / ``bronze_counts`` / ``compare`` /
``correction``)은 AWS 없이 단위 테스트한다.
"""
