422개 스킬 이펙트 팩 교체 방법 (ATLAS_WEBP_V1)
- 규격: 직업별 아틀라스 atlas/<직업>.webp 36장. 가로 672px(8프레임, 프레임당 84x84), 세로는 스킬 수 x 84px 행이에요. 행 순서는 sprites_index.json의 atlas_row와 같아요.
- 위치: assets/effects/sprites_index.json + skills_config.json + atlas 폴더
- 교체: 같은 직업의 atlas/<직업>.webp를 같은 규격으로 덮어쓰면 게임에 바로 반영돼요. 파일명과 행 순서를 바꾸지 마세요.
- 폴백: 아틀라스 파일이 없으면 예전 낱장 PNG(<직업>/NNN_이름.png)를 찾아서 재생해요. 낱장 PNG는 이제 기본 배포에 들어 있지 않아요.
- 재생: EffectPlayer가 스킬 ID나 이름으로 찾아서 재생해요. preloadJob(직업), spawn(ID 또는 이름, x, y, {onHit}) 지원.
- 설정: skills_config.json의 tier, archetype, scale, fps, hit_frame, offset_y, blend, cooldown_sec를 게임에 압축해 넣었어요. hit_frame이 실제 판정 순간에 맞춰져요.
- 테스트: effect_test.html + effect_player.js + skills_config.json을 로컬 서버로 열면 422개를 골라 재생할 수 있어요.
- GitHub 업로드: index.html, pack1.js~pack28.js, server.js와 함께 assets 폴더도 같은 저장소에 올려주세요. 예전 직업별 PNG 폴더는 더 이상 필요 없어서 지워도 돼요.
- 미리보기 파일만 열면 assets가 없어서 내장 이펙트로 대신 보여요. assets가 있으면 팩 그림이 본체를 대신하고 겹쳐 그리지 않아요.
