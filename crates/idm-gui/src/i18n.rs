use idm_core::{
    category::Category,
    queue::{DownloadQueue, MAIN_QUEUE, SYNC_QUEUE},
    segment::SegmentStatus,
    task::TaskStatus,
};

#[derive(Clone, Copy)]
pub struct Lang(pub bool);
impl Lang {
    pub fn t<'a>(self, key: &'a str) -> &'a str {
        if self.0 {
            return key;
        }
        match key {
            "Add URL" => "新建任务",
            "Batch download" => "批量下载",
            "Site grabber" => "站点抓取",
            "Resume" => "继续",
            "Pause" => "暂停",
            "Pause all" => "全部暂停",
            "Delete" => "删除",
            "Queues & scheduler" => "队列与计划",
            "Options" => "选项设置",
            "Clipboard monitor" => "剪贴板监控",
            "Limit" => "限速",
            "Downloads" => "下载管理",
            "All downloads" => "全部下载",
            "Unfinished" => "未完成",
            "Finished" => "已完成",
            "Categories" => "分类",
            "Queues" => "队列",
            "Start" => "启动",
            "Stop" => "停止",
            "Active" => "活动任务",
            "Total speed" => "总速度",
            "Global limit" => "全局限速",
            "Clipboard" => "剪贴板",
            "On" => "已开启",
            "Off" => "已关闭",
            "Unlimited" => "不限速",
            "Main Download Queue" => "主下载队列",
            "Synchronization Queue" => "同步队列",
            "General" => "常规",
            "Compressed" => "压缩包",
            "Documents" => "文档",
            "Music" => "音乐",
            "Programs" => "程序",
            "Video" => "视频",
            "Queued" => "等待中",
            "Downloading" => "下载中",
            "Paused" => "已暂停",
            "Verifying" => "校验中",
            "Completed" => "已完成",
            "Failed" => "失败",
            "Cancelled" => "已取消",
            "Pending" => "等待中",
            "Delete with file" => "删除任务及文件",
            "Delete task" => "删除任务",
            "Permanently delete this task and its downloaded file?" => {
                "永久删除此任务及其下载文件？"
            }
            "Remove this task from the download list?" => "从下载列表中移除此任务？",
            "Cancel" => "取消",
            "Close" => "关闭",
            "Message" => "消息",
            "Save error" => "保存失败",
            "Filename" => "文件名",
            "Size" => "大小",
            "Status / progress" => "状态 / 进度",
            "Speed" => "速度",
            "ETA" => "剩余时间",
            "Connections" => "连接数",
            "Category" => "分类",
            "Added time" => "添加时间",
            "Open file" => "打开文件",
            "Open folder" => "打开文件夹",
            "Progress details" => "下载详情",
            "Move to queue" => "移至队列",
            "Copy URL" => "复制链接",
            "No downloads in this view" => "当前列表没有下载任务",
            "Status" => "状态",
            "Downloaded" => "已下载",
            "Segments" => "分段下载",
            "Byte range" => "字节范围",
            "Task limit (B/s, 0 = unlimited)" => "任务限速（B/s，0 表示不限速）",
            "Cancel transfer" => "取消下载",
            "Save folder" => "保存目录",
            "Browse" => "浏览",
            "Enter an HTTP or HTTPS URL" => "请输入 HTTP 或 HTTPS 链接",
            "Use one Name: Value header per line" => "每行输入一个请求头，格式为“名称: 值”",
            "Invalid checksum" => "校验值格式不正确",
            "Remote file" => "远程文件",
            "Probe info" => "探测信息",
            "Automatic" => "自动识别",
            "Queue" => "队列",
            "Leave the folder empty to use the category folder." => {
                "保存目录留空时，文件将保存到对应的分类目录。"
            }
            "Request & verification" => "请求参数与校验",
            "Headers" => "请求头",
            "Authentication" => "身份验证",
            "None" => "无",
            "Basic" => "基本认证",
            "Bearer" => "令牌认证",
            "Username" => "用户名",
            "Password" => "密码",
            "Token" => "令牌",
            "Checksum" => "校验算法",
            "Digest" => "校验值",
            "HLS variant (0-based)" => "HLS 清晰度序号（从 0 开始）",
            "Start now" => "立即下载",
            "Add to queue" => "加入队列",
            "Wildcard URL" => "通配链接",
            "Import from clipboard" => "从剪贴板导入",
            "Preview" => "预览",
            "Root URL" => "起始链接",
            "Max depth" => "最大深度",
            "Domain scope" => "域名范围",
            "Same host" => "同一主机",
            "Same domain" => "同一主域",
            "Any domain" => "所有域名",
            "Include extensions" => "包含扩展名",
            "Exclude extensions" => "排除扩展名",
            "Start crawl" => "开始抓取",
            "Stop crawl" => "停止抓取",
            "pages" => "个页面",
            "files" => "个文件",
            "Download selected" => "下载选中项",
            "Notify" => "通知",
            "Exit application" => "退出程序",
            "Sleep computer" => "使计算机睡眠",
            "Shut down computer" => "关闭计算机",
            "Daily" => "每天",
            "Weekly" => "每周",
            "Once" => "仅一次",
            "Select at least one weekday" => "请至少选择一天",
            "Invalid local time" => "本地时间无效",
            "Start queue" => "启动队列",
            "Stop queue" => "停止队列",
            "New queue name" => "新队列名称",
            "Create queue" => "创建队列",
            "Concurrent downloads" => "同时下载数",
            "When finished" => "完成后执行",
            "Enable schedule" => "启用计划",
            "Repeat" => "执行频率",
            "Date (YYYY-MM-DD)" => "日期（年-月-日）",
            "Weekdays" => "执行日期",
            "Mon" => "周一",
            "Tue" => "周二",
            "Wed" => "周三",
            "Thu" => "周四",
            "Fri" => "周五",
            "Sat" => "周六",
            "Sun" => "周日",
            "Start time (HH:MM)" => "开始时间（时:分）",
            "Stop time (optional)" => "停止时间（可选）",
            "Sync interval (min, 0 = off)" => "同步间隔（分钟，0 表示关闭）",
            "Apply queue settings" => "应用队列设置",
            "Queue order" => "任务顺序",
            "Top" => "置顶",
            "Up" => "上移",
            "Down" => "下移",
            "Bottom" => "置底",
            "Language" => "显示语言",
            "Default connections" => "默认连接数",
            "Existing files" => "文件已存在时",
            "Auto rename" => "自动重命名",
            "Overwrite" => "覆盖",
            "Skip" => "跳过",
            "Proxy" => "代理模式",
            "System" => "系统代理",
            "Proxy URL" => "代理地址",
            "Retries" => "重试次数",
            "Global limit (B/s, 0 = unlimited)" => "全局限速（B/s，0 表示不限速）",
            "Choose a default folder" => "请选择默认保存目录",
            "Check the proxy scheme" => "代理地址协议与所选模式不符",
            "New category" => "新建分类",
            "Name" => "名称",
            "Extensions" => "扩展名",
            "MIME types" => "MIME 类型",
            "Save category" => "保存分类",
            "Delete category" => "删除分类",
            "Domain" => "域名",
            "Extension" => "扩展名",
            "Regular expression" => "正则表达式",
            "Wildcard" => "通配符",
            "New rule" => "新建规则",
            "Match" => "匹配方式",
            "Pattern" => "匹配内容",
            "Enabled" => "启用",
            "Save rule" => "保存规则",
            "Delete rule" => "删除规则",
            "Network & proxy" => "网络与代理",
            "Exclusion rules" => "排除规则",
            "Browser integration" => "浏览器集成",
            "Desktop IPC" => "本地通信服务",
            "Browser requests this session" => "本次会话收到的浏览器请求",
            "Apply settings" => "应用设置",
            "Show window" => "显示窗口",
            "Exit" => "退出",
            _ => key,
        }
    }
    pub fn category(self, c: &Category) -> &str {
        if (1..=6).contains(&c.id.as_u128()) {
            self.t(&c.name)
        } else {
            &c.name
        }
    }
    pub fn queue(self, q: &DownloadQueue) -> &str {
        if q.id == MAIN_QUEUE || q.id == SYNC_QUEUE {
            self.t(&q.name)
        } else {
            &q.name
        }
    }
    pub fn status(self, s: TaskStatus) -> &'static str {
        self.t(match s {
            TaskStatus::Queued => "Queued",
            TaskStatus::Downloading => "Downloading",
            TaskStatus::Paused => "Paused",
            TaskStatus::Verifying => "Verifying",
            TaskStatus::Completed => "Completed",
            TaskStatus::Failed => "Failed",
            TaskStatus::Cancelled => "Cancelled",
        })
    }
    pub fn segment(self, s: SegmentStatus) -> &'static str {
        self.t(match s {
            SegmentStatus::Pending => "Pending",
            SegmentStatus::Downloading => "Downloading",
            SegmentStatus::Paused => "Paused",
            SegmentStatus::Completed => "Completed",
            SegmentStatus::Failed => "Failed",
        })
    }
    pub fn on(self, v: bool) -> &'static str {
        self.t(if v { "On" } else { "Off" })
    }
    pub fn limit(self, rate: Option<u64>) -> String {
        rate.filter(|n| *n > 0)
            .map(|n| format!("{}/s", bytes(n)))
            .unwrap_or_else(|| self.t("Unlimited").to_owned())
    }
}
pub fn bytes(n: u64) -> String {
    let mut value = n as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"] {
        if value < 1024. || unit == "TiB" {
            return if unit == "B" {
                format!("{n} B")
            } else {
                format!("{value:.1} {unit}")
            };
        }
        value /= 1024.;
    }
    unreachable!()
}
pub fn eta(seconds: Option<u64>) -> String {
    seconds
        .map(|s| format!("{:02}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60))
        .unwrap_or_else(|| "—".into())
}
