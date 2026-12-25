# 더월드 (THE WORLD)

모바일 뷰포트(`100dvh`, safe-area 반영) 대응 웹 RPG 프로토타입입니다.

## GitHub Pages 배포 방법
1. 이 저장소에 `index.html`을 업로드합니다. (스프라이트 이미지가 있다면 같은 루트에 함께 올립니다.)
2. **Settings → Pages**에서 Branch를 `main`, Folder를 `/ (root)`로 설정하고 저장합니다.
3. 생성된 `https://<사용자명>.github.io/<저장소명>/` 주소로 접속합니다.

## 주요 변경 사항
- 모바일 브라우저 주소창/하단 바 잘림 방지를 위한 `100dvh` 및 `env(safe-area-inset-bottom)` 적용
- 상태창의 `초기화` 버튼 제거
- 상단 메뉴에 `시작화면` 복귀 버튼 추가
