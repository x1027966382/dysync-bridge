//! Style-category taxonomy (scheme A+B).
//!
//! A: Douyin's official `video_tag` hierarchy, synced by dysync into
//! tag1/tag2/tag3, is the strongest signal. B: a keyword mapping over
//! tag1-3 + title hashtags + title keywords normalizes the official
//! taxonomy into the styles the app shows as chips. Videos with no
//! confident direct signal stay uncategorized (`category IS NULL`,
//! surfaced as 其他) until the author-majority vote in db.rs fills them.
//!
//! Scoring: finer official tags outweigh coarser ones (tag3 > tag2 >
//! tag1, so 生活/美食 resolves to 美食), hashtags outweigh plain title
//! keywords. Rules are ordered specific-first for tie-breaking.

/// Bump when the taxonomy changes; Db::open recomputes materialized
/// categories for existing databases whose stored version differs.
pub const TAXONOMY_VERSION: i64 = 1;

pub const OTHER: &str = "其他";

/// All styles in display/tie-break order (specific before broad).
pub const STYLES: &[&str] = &[
    "萌宠", "汽车", "游戏", "舞蹈", "美食", "体育", "旅行", "科技", "时尚", "颜值", "音乐",
    "影视", "搞笑", "情感", "知识", "日常", OTHER,
];

struct Rule {
    style: &'static str,
    keywords: &'static [&'static str],
}

/// Keyword table. The style name itself is always an implicit keyword.
/// Short keywords (<2 chars, e.g. 猫/狗, or latin <3 chars, e.g. ai/dj)
/// only match exact tags/hashtags, never title substrings.
const RULES: &[Rule] = &[
    Rule { style: "萌宠", keywords: &["萌宠", "宠物", "猫咪", "狗狗", "仓鼠", "兔子", "鹦鹉", "养猫", "养狗", "铲屎官", "猫", "狗"] },
    Rule { style: "汽车", keywords: &["汽车", "车评", "新能源车", "摩托车", "机车", "改装车", "驾驶", "赛车", "电动车", "房车", "越野"] },
    Rule { style: "游戏", keywords: &["游戏", "电竞", "王者荣耀", "原神", "英雄联盟", "和平精英", "绝地求生", "手游", "单机游戏", "主机游戏", "steam", "minecraft", "我的世界"] },
    Rule { style: "舞蹈", keywords: &["舞蹈", "跳舞", "街舞", "爵士舞", "民族舞", "广场舞", "芭蕾", "拉丁舞", "宅舞", "编舞", "dance"] },
    Rule { style: "美食", keywords: &["美食", "烹饪", "做菜", "菜谱", "探店", "吃播", "烘焙", "甜点", "火锅", "烧烤", "小吃", "料理", "厨房", "food"] },
    Rule { style: "体育", keywords: &["体育", "足球", "篮球", "健身", "运动", "跑步", "瑜伽", "游泳", "乒乓球", "羽毛球", "网球", "拳击", "格斗", "滑雪", "钓鱼", "台球"] },
    Rule { style: "旅行", keywords: &["旅行", "旅游", "风景", "景点", "自驾游", "露营", "徒步", "航拍", "户外", "探险"] },
    Rule { style: "科技", keywords: &["科技", "数码", "手机", "电脑", "人工智能", "机器人", "互联网", "软件", "编程", "芯片", "电子产品", "ai"] },
    Rule { style: "时尚", keywords: &["时尚", "穿搭", "美妆", "化妆", "护肤", "发型", "潮流", "时装", "模特", "口红", "服装", "奢侈品"] },
    Rule { style: "颜值", keywords: &["颜值", "美女", "帅哥", "变装", "女神", "男神", "小姐姐", "小哥哥", "明星", "偶像", "cosplay", "cos"] },
    Rule { style: "音乐", keywords: &["音乐", "歌曲", "唱歌", "翻唱", "吉他", "钢琴", "乐器", "说唱", "演唱会", "民谣", "摇滚", "古筝", "二胡", "架子鼓", "bgm", "rap", "dj"] },
    Rule { style: "影视", keywords: &["影视", "电影", "电视剧", "短剧", "动漫", "动画", "综艺", "影评", "影视解说", "电影解说", "追剧", "剧集", "纪录片"] },
    Rule { style: "搞笑", keywords: &["搞笑", "幽默", "段子", "喜剧", "整蛊", "沙雕", "爆笑", "脱口秀", "相声", "小品", "逗笑", "funny"] },
    Rule { style: "情感", keywords: &["情感", "爱情", "恋爱", "婚姻", "夫妻", "情侣", "分手", "治愈", "励志", "人生感悟", "情感语录", "心理咨询"] },
    Rule { style: "知识", keywords: &["知识", "教育", "学习", "历史", "人文社科", "人文", "科学", "科普", "财经", "军事", "法律", "文化", "地理", "读书", "考试", "英语", "数学", "物理", "化学", "生物", "心理学", "新闻", "资讯"] },
    Rule { style: "日常", keywords: &["日常", "生活记录", "生活", "vlog", "农村", "三农", "乡村", "家庭", "亲子", "萌娃", "职场", "家居", "社会", "生活技巧", "手工", "母婴"] },
];

fn normalize(s: &str) -> String {
    s.chars()
        .filter(|c| !c.is_whitespace() && !matches!(c, '-' | '_' | '/' | '·' | '|' | '，' | '。'))
        .flat_map(|c| c.to_lowercase())
        .collect()
}

/// Hashtags from a Douyin title/desc: `#舞蹈挑战 好看` -> ["舞蹈挑战"].
fn hashtags(title: &str) -> Vec<String> {
    title
        .split('#')
        .skip(1)
        .filter_map(|seg| {
            let tok: String = seg
                .chars()
                .take_while(|c| !c.is_whitespace() && !matches!(c, '，' | '。' | '！' | '？' | ',' | '.' | '!' | '?'))
                .collect();
            let tok = normalize(&tok);
            if tok.is_empty() { None } else { Some(tok) }
        })
        .collect()
}

/// Direct classification from official tags + title. `None` means no
/// confident signal (caller may fill via author vote, else 其他).
pub fn classify(title: &str, tags: &[&str]) -> Option<&'static str> {
    let norm_tags: Vec<String> = tags.iter().map(|t| normalize(t)).filter(|t| !t.is_empty()).collect();
    let norm_title = normalize(title);
    let tags_hash = hashtags(title);

    let mut best: Option<(&'static str, i32)> = None;
    for rule in RULES {
        let mut score = 0i32;
        let mut hits = 0i32;
        for kw in rule.keywords {
            let kw = normalize(kw);
            let mut kw_score = 0i32;
            for (i, tag) in norm_tags.iter().enumerate() {
                // Finer official level wins: tag3 (i=2) > tag2 > tag1.
                let (exact, contains) = match i {
                    0 => (70, 60),
                    1 => (85, 75),
                    _ => (100, 90),
                };
                if tag == &kw {
                    kw_score = kw_score.max(exact);
                } else if tag.contains(&kw) {
                    kw_score = kw_score.max(contains);
                }
            }
            for h in &tags_hash {
                if h == &kw {
                    kw_score = kw_score.max(75);
                } else if h.contains(&kw) {
                    kw_score = kw_score.max(65);
                }
            }
            // Title substrings are weak and false-positive prone for
            // short keywords (猫腻, "ai" inside english words).
            if kw.chars().count() >= 2 && !(kw.is_ascii() && kw.len() < 3) && norm_title.contains(&kw) {
                kw_score = kw_score.max(30);
            }
            if kw_score > 0 {
                hits += 1;
                score = score.max(kw_score);
            }
        }
        if score > 0 {
            // Small bonus for corroborating keywords, capped.
            score += ((hits - 1).max(0) * 5).min(10);
            if best.map(|(_, s)| score > s).unwrap_or(true) {
                best = Some((rule.style, score));
            }
        }
    }
    best.map(|(style, _)| style)
}

/// Author-majority vote: a style wins when the author has at least 5
/// directly-categorized videos and >=70% of them share that style.
pub fn author_majority<'a>(counts: impl Iterator<Item = (&'a str, i64)>) -> Option<&'a str> {
    let counts: Vec<(&str, i64)> = counts.filter(|(_, n)| *n > 0).collect();
    let total: i64 = counts.iter().map(|(_, n)| *n).sum();
    if total < 5 {
        return None;
    }
    let (style, n) = counts.into_iter().max_by_key(|(_, n)| *n)?;
    if n * 100 >= total * 70 {
        Some(style)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_tags_map_to_styles() {
        assert_eq!(classify("", &["美食", "探店"]), Some("美食"));
        assert_eq!(classify("", &["人文社科", "历史"]), Some("知识"));
        assert_eq!(classify("", &["动漫"]), Some("影视"));
        assert_eq!(classify("", &["三农"]), Some("日常"));
        assert_eq!(classify("", &["萌宠", "猫咪"]), Some("萌宠"));
    }

    #[test]
    fn finer_tag_outweighs_coarse_tag() {
        // 生活 (tag1, broad) + 美食 (tag2, specific) -> 美食
        assert_eq!(classify("", &["生活", "美食"]), Some("美食"));
        assert_eq!(classify("", &["娱乐", "舞蹈", "街舞"]), Some("舞蹈"));
        // Only a broad unmapped official tag: no confident style.
        assert_eq!(classify("", &["娱乐"]), None);
        assert_eq!(classify("", &[]), None);
    }

    #[test]
    fn hashtag_and_title_signals() {
        assert_eq!(classify("新学的 #街舞挑战 太难了", &[]), Some("舞蹈"));
        assert_eq!(classify("家常菜谱分享 #美食", &[]), Some("美食"));
        assert_eq!(classify("王者荣耀五杀集锦", &[]), Some("游戏"));
        // Hashtag beats a stray title keyword of another style.
        assert_eq!(classify("听着音乐做饭 #美食教程", &[]), Some("美食"));
        // Short keywords do not fire on title substrings.
        assert_eq!(classify("这里面有猫腻", &[]), None);
        assert_eq!(classify("今天的日常记录", &["娱乐"]), Some("日常"));
    }

    #[test]
    fn author_majority_thresholds() {
        assert_eq!(author_majority([("舞蹈", 7), ("颜值", 3)].into_iter()), Some("舞蹈"));
        assert_eq!(author_majority([("舞蹈", 6), ("颜值", 4)].into_iter()), None, "60% < 70%");
        assert_eq!(author_majority([("舞蹈", 4)].into_iter()), None, "needs >=5 categorized");
        assert_eq!(author_majority([("舞蹈", 5)].into_iter()), Some("舞蹈"));
        assert_eq!(author_majority(std::iter::empty()), None);
    }
}
