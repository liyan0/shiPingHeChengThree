# GitHub 推送规则

## 推送目标
- 仓库地址：https://github.com/liyan0/shiPingHeChengTwo
- 推送到 master 分支

## 推送方式
- 创建临时分支 `temp-push` 进行操作，完成后删除，**不影响本地 master 分支**
- 推送完成后删除临时分支和远端 remote

## 不推送的内容（只保留空文件夹）
- `input/` 目录下所有内容（背景音乐、叠加素材、橱窗素材、视频素材等）
- `input/` 只提交一个空的 `.gitkeep` 占位文件
- `output/` 目录内容（已在 .gitignore 中）
- `config.json`（含 API key，已在 .gitignore 中）
- `bin/ffmpeg.exe`、`bin/ffprobe.exe`（超过 GitHub 100MB 限制）

## 操作步骤

```bash
# 1. 创建临时分支
git checkout -b temp-push

# 2. 从 git 索引中移除 input 目录内容和大文件
git rm -r --cached input/
git rm --cached bin/ffmpeg.exe bin/ffprobe.exe

# 3. 更新 .gitignore，忽略 input 所有内容
# 在 .gitignore 中添加：
# input/*
# !input/.gitkeep
# bin/ffmpeg.exe
# bin/ffprobe.exe

# 4. 添加 input/.gitkeep 占位
touch input/.gitkeep

# 5. 提交
git add -A
git commit -m "temp: 清理input素材，只保留空目录占位"

# 6. 清除历史中的大文件（避免 GitHub 100MB 限制报错）
FILTER_BRANCH_SQUELCH_WARNING=1 git filter-branch --force --index-filter \
  'git rm --cached --ignore-unmatch bin/ffmpeg.exe bin/ffprobe.exe' \
  --prune-empty --tag-name-filter cat -- --all

# 7. 添加远端并推送（使用本机代理端口 7897）
git remote add new-origin https://github.com/liyan0/shiPingHeChengTwo.git
git config --global http.proxy http://127.0.0.1:7897
git push new-origin temp-push:master

# 8. 清理：切回 master，删除临时分支和远端
git checkout master
git branch -D temp-push
git remote remove new-origin
git config --global --unset http.proxy
```

## 注意事项
- `git rm --cached` 只从 Git 索引中移除，**不删除本地文件**
- 代理端口为本机 **7897**（Clash 等代理工具监听端口）
- filter-branch 只重写 temp-push 分支历史，master 分支不受影响
- 推送成功后务必执行清理步骤，恢复原状
