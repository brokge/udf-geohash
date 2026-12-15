package com.tockdata;

import org.apache.hadoop.hive.ql.exec.Description;
import org.apache.hadoop.hive.ql.exec.UDF;

import java.util.HashSet;
import java.util.Set;

/**
 * 检测英文字符串是否包含中文汉字的拼音
 *
 * @author chenlw
 * @date 2026/12/14
 */
@Description(
        name = "ContainsPinyinUDF",
        value = "_FUNC_(String input) - Returns Boolean indicating whether the input string contains Chinese pinyin",
        extended = "Example:\n  > SELECT _FUNC_('zhongguo');  -- true\n  > SELECT _FUNC_('hello');     -- false"
)
public class ContainsPinyinUDF extends UDF {

    /**
     * 标准普通话拼音音节表（不含声调，ü 记作 v，如 lv/nv/lve/nue）。
     * <p>
     * 采用人工整理的常用音节集合，而非遍历全部 CJK 字符推导，
     * 避免收录 "ra" 这类仅存在于生僻字中的非标准音节，从而减少
     * "RAHAMAN"（ra+ha+man）这种英文词的误判。
     */
    private static final Set<String> PINYIN_SET = new HashSet<>();

    private static final String[] STANDARD_SYLLABLES = {
            // 零声母
            "a", "ai", "an", "ang", "ao",
            "e", "ei", "en", "eng", "er",
            "o", "ou",
            // b p m f
            "ba", "bai", "ban", "bang", "bao", "bei", "ben", "beng", "bi", "bian", "biao", "bie", "bin", "bing", "bo", "bu",
            "pa", "pai", "pan", "pang", "pao", "pei", "pen", "peng", "pi", "pian", "piao", "pie", "pin", "ping", "po", "pou", "pu",
            "ma", "mai", "man", "mang", "mao", "me", "mei", "men", "meng", "mi", "mian", "miao", "mie", "min", "ming", "miu", "mo", "mou", "mu",
            "fa", "fan", "fang", "fei", "fen", "feng", "fo", "fou", "fu",
            // d t n l
            "da", "dai", "dan", "dang", "dao", "de", "dei", "deng", "di", "dian", "diao", "die", "ding", "diu", "dong", "dou", "du", "duan", "dui", "dun", "duo",
            "ta", "tai", "tan", "tang", "tao", "te", "teng", "ti", "tian", "tiao", "tie", "ting", "tong", "tou", "tu", "tuan", "tui", "tun", "tuo",
            "na", "nai", "nan", "nang", "nao", "ne", "nei", "nen", "neng", "ni", "nian", "niang", "niao", "nie", "nin", "ning", "niu", "nong", "nou", "nu", "nuan", "nue", "nuo", "nv",
            "la", "lai", "lan", "lang", "lao", "le", "lei", "leng", "li", "lia", "lian", "liang", "liao", "lie", "lin", "ling", "liu", "long", "lou", "lu", "luan", "lun", "luo", "lv", "lve",
            // g k h
            "ga", "gai", "gan", "gang", "gao", "ge", "gei", "gen", "geng", "gong", "gou", "gu", "gua", "guai", "guan", "guang", "gui", "gun", "guo",
            "ka", "kai", "kan", "kang", "kao", "ke", "ken", "keng", "kong", "kou", "ku", "kua", "kuai", "kuan", "kuang", "kui", "kun", "kuo",
            "ha", "hai", "han", "hang", "hao", "he", "hei", "hen", "heng", "hong", "hou", "hu", "hua", "huai", "huan", "huang", "hui", "hun", "huo",
            // j q x
            "ji", "jia", "jian", "jiang", "jiao", "jie", "jin", "jing", "jiong", "jiu", "ju", "juan", "jue", "jun",
            "qi", "qia", "qian", "qiang", "qiao", "qie", "qin", "qing", "qiong", "qiu", "qu", "quan", "que", "qun",
            "xi", "xia", "xian", "xiang", "xiao", "xie", "xin", "xing", "xiong", "xiu", "xu", "xuan", "xue", "xun",
            // zh ch sh r
            "zha", "zhai", "zhan", "zhang", "zhao", "zhe", "zhei", "zhen", "zheng", "zhi", "zhong", "zhou", "zhu", "zhua", "zhuai", "zhuan", "zhuang", "zhui", "zhun", "zhuo",
            "cha", "chai", "chan", "chang", "chao", "che", "chen", "cheng", "chi", "chong", "chou", "chu", "chuai", "chuan", "chuang", "chui", "chun", "chuo",
            "sha", "shai", "shan", "shang", "shao", "she", "shei", "shen", "sheng", "shi", "shou", "shu", "shua", "shuai", "shuan", "shuang", "shui", "shun", "shuo",
            "re", "ren", "reng", "ri", "rong", "rou", "ru", "rua", "ruan", "rui", "run", "ruo",
            // z c s
            "za", "zai", "zan", "zang", "zao", "ze", "zei", "zen", "zeng", "zi", "zong", "zou", "zu", "zuan", "zui", "zun", "zuo",
            "ca", "cai", "can", "cang", "cao", "ce", "cen", "ceng", "ci", "cong", "cou", "cu", "cuan", "cui", "cun", "cuo",
            "sa", "sai", "san", "sang", "sao", "se", "sen", "seng", "si", "song", "sou", "su", "suan", "sui", "sun", "suo",
            // y w
            "ya", "yan", "yang", "yao", "ye", "yi", "yin", "ying", "yo", "yong", "you", "yu", "yuan", "yue", "yun",
            "wa", "wai", "wan", "wang", "wei", "wen", "weng", "wo", "wu",
    };

    static {
        for (String syllable : STANDARD_SYLLABLES) {
            PINYIN_SET.add(syllable);
        }
    }

    /**
     * 判断输入字符串是否包含（可完全分解为）中文拼音音节
     *
     * @param input 英文字符串（不区分大小写，忽略空格和非字母字符作为分隔）
     * @return true 如果字符串由合法拼音音节组成；false 否则
     */
    public Boolean evaluate(String input) {
        if (input == null || input.trim().isEmpty()) {
            return false;
        }

        // 按非字母字符分割为多个 token，逐个判断
        String[] tokens = input.toLowerCase().split("[^a-z]+");
        for (String token : tokens) {
            if (token.isEmpty()) {
                continue;
            }
            if (canSegment(token)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 使用 Word Break DP 判断一个纯小写字母串是否能被完全切分为合法拼音音节
     */
    private boolean canSegment(String word) {
        int len = word.length();
        // dp[i] 表示 word[0..i-1] 能否被完全切分为拼音音节
        boolean[] dp = new boolean[len + 1];
        dp[0] = true;

        // 拼音最长音节约为 6 个字母（如 "zhuang"），设置上限避免无效遍历
        int maxSylLen = 6;

        for (int i = 1; i <= len; i++) {
            for (int j = Math.max(0, i - maxSylLen); j < i; j++) {
                if (dp[j] && PINYIN_SET.contains(word.substring(j, i))) {
                    dp[i] = true;
                    break;
                }
            }
        }
        return dp[len];
    }

    public static void main(String[] args) {
        ContainsPinyinUDF udf = new ContainsPinyinUDF();

        String[] testCases = {
                "zhongguo",       // true  - 中国
                "beijing",        // true  - 北京
                "shanghai",       // true  - 上海
                "zhuangyuan",     // true  - 状元
                "hello",          // false - 非拼音
                "world",          // false - 非拼音
                "JACK WANG APPLE", // true  - WANG 是"王"的拼音
                "xian",           // true  - 西安/县
                "lvshi",          // true  - 律师 (lv)
                "test123",        // false
                "123456",         // false
                "abcde",          // false
                "HuoLala",        // true  - Huo 是"火"的拼音
                "RAHAMAN ASIBUR", // false - 阿拉伯人名，ra 非标准音节，无法完整切分
                null,             // false
                "",               // false
        };

        System.out.println("Pinyin dictionary size: " + PINYIN_SET.size());
        for (String tc : testCases) {
            System.out.println(tc + " => " + udf.evaluate(tc));
        }
    }
}
