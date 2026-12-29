package starter;

/** 예약한 이체 하나. runAt 은 1970년 1월 1일 0시(UTC)부터 센 밀리초다. */
record Transfer(String id, String fromAccount, String toAccount, long amount, long runAt) {}
