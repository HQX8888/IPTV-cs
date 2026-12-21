# IPTV-cs
直播源测速整合

生成效果
best_sorted.m3u

m3u
#EXTM3U
#EXTINF:-1 group-title="更新时间",📅 2026-12-21 12:03:45 可用182条
http://0.0.0.0/
#EXTINF:-1 group-title="央视频道",CCTV1
http://example.com/cctv1.m3u8
#EXTINF:-1 group-title="卫视频道",湖南卫视
http://example.com/hunan.m3u8
best_sorted.txt

text
更新时间,#genre#
📅 2026-12-21 12:03:45 可用182条,http://0.0.0.0/
央视频道,#genre#
CCTV1,http://example.com/cctv1.m3u8
卫视频道,#genre#
湖南卫视,http://example.com/hunan.m3u8
TVBox 里打开直播列表，第一个分组就是“更新时间”，里面一条频道名直接显示日期、时间、可用数量。

✅ 使用步骤
仓库根目录建 sources.txt，把你的 m3u/txt 地址逐行贴进去。

.github/workflows/ 下建 iptv.py 和 update.yml，分别粘贴上面内容。

Settings → Actions → General → Workflow permissions 选 Read and write permissions，保存。

Actions 页面找到 IPTV Test and Merge，点 Run workflow 手动跑一次，确认绿色勾。

之后每天北京时间 12:00 自动跑；想立刻刷新时间牌，也随时手动触发即可，显示的就是触发那一刻的北京时间。

🔗 订阅地址
text
https://raw.githubusercontent.com/你的用户名/你的仓库/main/best_sorted.m3u。
https://raw.githubusercontent.com/你的用户名/你的仓库/main/best_sorted.txt。
.m3u：VLC、APTV、TiviMate 等通用播放器。

.txt：TVBox、DIYP、超级直播等吃 #genre# 的空壳软件。

⚠️ 提醒
“更新时间”那条点不播是正常的，它是信息牌，URL 是占位地址 http://0.0.0.0/。

手动和定时触发显示的时间，都是脚本运行那一刻的北京时间，不存在写死的情况。

TVBox 刷新后还是旧时间：清一下直播源缓存或重新加载配置。

可用条数太少：把 MIN_SPEED_KB 从 500 降到 200；想更严格就提到 1000。

云端测速和本地网络有差异：GitHub Runner 在海外，筛出来的源在你家电视上未必都流畅，这是云端方案的通病。
