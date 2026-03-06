// k6에서 HTTP 요청을 보내기 위한 모듈
import http from "k6/http";
// 요청 결과 검증(check)과 가상 사용자 대기(sleep)를 위한 모듈
import { check, sleep } from "k6";

// k6 테스트 옵션 설정
export const options = {
    vus: 50, // Virtual Users (동시에 요청을 보내는 사용자 수)
    duration: "30s", // 테스트 전체 실행 시간
    thresholds: {
        http_req_duration: ['p(95)<200'], // 95%의 요청이 200ms 이하로 응답해야 함
    }
};

// 각 가상 사용자(VU)가 반복 실행하는 함수
export default function() {

    // 테스트할 API 엔드포인트
    // query-service의 "최근 metric 조회 API"
    const symbol = "BTCUSDT"; // 테스트할 심볼
    const url = `http://localhost:8081/api/metrics/latest?symbol=${symbol}`;

    // GET 요청 전송
    const res = http.get(url);

    // 응답 검증
    // status code가 200이면 성공으로 체크
    check(res, {
        "status 200": (r) => r.status === 200,
    });

    // 다음 요청까지 잠깐 대기
    // 너무 빠르게 요청을 보내면 비현실적인 부하가 될 수 있어서 약간의 딜레이를 둠
    sleep(0.01);
}