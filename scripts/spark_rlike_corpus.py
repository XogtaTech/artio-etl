r"""Run a corpus of Java regular expressions through Spark's RLIKE.

The oracle for internal/predicate/javaregex.go: each (pattern, subject) pair is
sent to a live Spark (java.util.regex.Matcher.find, as RLIKE does) and the
answer, or the error, is written to internal/predicate/testdata/rlike_corpus.json.
javaregex_test.go replays the file with no Spark needed and holds the engine to
it: a pair Spark answers must be answered the same or its pattern refused
(and listed as a known refusal), and a pair Spark rejects must be refused.

Refresh after changing the corpus (needs the same JDK 17 and pyspark as
internal/predicate/sql_inventory_test.go finds):

  JAVA_HOME=/opt/homebrew/opt/openjdk@17 \
  PYTHONPATH=/opt/homebrew/opt/apache-spark/libexec/python:<py4j zip> \
  .bench-venv/bin/python scripts/spark_rlike_corpus.py

The JDK matters for \b and \B, whose meaning changed in JDK 19 (see
javaregex.go); the golden is the JDK 17 answer.
"""
import json
import os
import sys

# (pattern, [subjects])
NL="\n"
cases = [
 ("a(?=1)", ["a1","a2","b1"]),
 ("a(?!1)", ["a1","a2","a"]),
 ("(?<=a)1", ["a1","b1","1"]),
 ("(?<!a)1", ["a1","b1","1"]),
 ("(?<=a|xy)1", ["a1","xy1","z1"]),
 ("(?<=a+)b", ["aab","b","ab"]),
 ("(?<=a*)b", ["b","cb"]),
 ("(?<=a{1,3})b", ["aab","b","aaaab"]),
 ("^a++b", ["aab","b","ab"]),
 ("^a*+a", ["aaa","a"]),
 ("^(?>a|ab)c", ["abc","ac"]),
 ("^(?>a+)b", ["aab","aac"]),
 ("^a?+a", ["a","aa"]),
 ("^a{1,2}+a", ["aa","aaa"]),
 ("[[:alpha:]]", ["abc","xyz","AB",":"]),
 ("^[[:alpha:]]+$", ["alp","abc","a:"]),
 ("\\p{L}", ["é","1","a"]),
 ("\\p{Lu}", ["a","A","É"]),
 ("\\P{L}", ["a","1","é"]),
 ("\\pL", ["é","1"]),
 ("\\PL", ["é","1"]),
 ("\\p{Alpha}", ["é","a","1"]),
 ("\\p{Digit}", ["٣","3"]),
 ("\\p{Punct}", ["a","!","é","_"]),
 ("\\p{Upper}", ["É","A","a"]),
 ("\\p{Lower}", ["é","a","A"]),
 ("\\p{Alnum}", ["é","1","_"]),
 ("\\p{Space}", [" ","\u00a0","\t"]),
 ("\\p{XDigit}", ["g","F","٣"]),
 ("\\p{ASCII}", ["é","a"]),
 ("\\p{Nd}", ["٣","a","3"]),
 ("\\p{Zs}", ["\u00a0"," ","a"]),
 ("[\\p{Lu}x]", ["a","A","x"]),
 ("[^\\p{L}]", ["a","1"]),
 ("[\\P{L}]", ["a","1"]),
 ("(a)\\1", ["aa","ab"]),
 ("(\\w)\\1", ["aa","ab","éé"]),
 ("(?<c>a)\\k<c>", ["aa","ab"]),
 ("(a)(b)\\2\\1", ["abba","abab"]),
 ("(a)\\10", ["a0","a"]),
 ("\\ba", ["a","ba","éa"," a"]),
 ("a\\b", ["a","ab","a\r","a٣"]),
 ("\\Ba", ["a","ba","éa"]),
 ("(?i)ab", ["AB","aB","xx"]),
 ("(?i)\u00c9A", ["éa","ÉA"]),
 ("(?i)k", ["K","\u212a","k"]),
 ("(?i)[a-c]+$", ["ABC","d","xAbC"]),
 ("(?i)[^a]", ["A","a","b"]),
 ("(?i)\\w", ["_","é"]),
 ("^(?i:a)B", ["AB","Ab","ab"]),
 ("^a(?i)B", ["aB","AB","ab"]),
 ("^((?i)a)b", ["Ab","AB"]),
 ("(?-i)ab", ["ab","AB"]),
 ("(?i)(?-i)a", ["A","a"]),
 ("(?s)a.b", ["a\nb","a\rb","ab"]),
 ("a(?s:.)b", ["a\nb","a\rb"]),
 ("a.b", ["a\nb","a\rb","a\u0085b","a\u2028b","a\u2029b","axb","a\u00a0b"]),
 ("^abc$", ["abc","abc\n","abc\r\n","abc\r","abc\u0085","abc\u2028","abc\n\n","abc\r\n\r\n","abc\n\r"]),
 ("abc$", ["xabc\n","abcd"]),
 ("abc\\Z", ["abc","abc\n","abc\r\n","abc\u2029","abc\n\n"]),
 ("abc\\z", ["abc","abc\n"]),
 ("\\Aabc", ["abc","xabc"]),
 ("b$", ["ab\r\n","a\rb","ab\n\r"]),
 ("^$", ["","\n","\r\n","a"]),
 ("$", ["","a","a\n"]),
 ("^a", ["a","ba"]),
 ("\\d", ["٣","3","a"]),
 ("\\D", ["٣","3"]),
 ("\\w", ["é","_","٣","-"]),
 ("\\W", ["é","_","-"]),
 ("\\s", ["\u00a0","\u0085"," ","\u000b","\f","\u2003"]),
 ("\\S", [" ","\u00a0"]),
 ("[\\d]", ["٣","3"]),
 ("[\\w]", ["é","a"]),
 ("[\\s]", ["\u00a0"," "]),
 ("[a-c[x-z]]", ["b","y","m"]),
 ("^[a-c[x-z]]+$", ["abxy","abm"]),
 ("[^a-c]", ["a","d"]),
 ("^[a-]+$", ["a-","b"]),
 ("^[-a]+$", ["-a","b"]),
 ("^[a\\-z]+$", ["a-z","b"]),
 ("[\\n]", ["\n","n"]),
 ("[\\]]", ["]","a"]),
 ("[\\[]", ["[","a"]),
 ("[a\\\\]", ["\\","a","b"]),
 ("[.]", [".","a"]),
 ("[$^]", ["^","$","a"]),
 ("[\\x41-\\x43]", ["B","D"]),
 ("[\\u0041-\\u0043]", ["B","D"]),
 ("[a-z&&[^aeiou]]", ["b","a"]),
 ("[\\w&&[^\\d]]", ["a","1"]),
 ("[a-c&&b]", ["b","a"]),
 ("[^a[bc]]", ["a","d"]),
 ("^[a-z]{2}$", ["ab","a","abc"]),
 ("^a{2}$", ["aa","a"]),
 ("^a{1,}b", ["aab","b"]),
 ("^a*?b", ["aab","b"]),
 ("^a+?b", ["aab","b"]),
 ("^(?:ab|a)c", ["abc","ac"]),
 ("\\Qa.b\\E", ["a.b","axb"]),
 ("\\Qa1", ["a1"]),
 ("^\\x41", ["A","B"]),
 ("^\\x{41}", ["A","B"]),
 ("^\\u0041", ["A","B"]),
 ("^\\t", ["\t","t"]),
 ("^\\e", ["\u001b","e"]),
 ("^\\a", ["\u0007","a"]),
 ("x\\\\y", ["x\\y","xy"]),
 ("^(a|)b", ["b","ab","cb"]),
 ("", ["","a"]),
 ("^\\.", [".","a"]),
 ("1|b$", ["a1","ab","bc"]),
 ("^(?:a|b)+$", ["abab","abc"]),
 ("(a)(b)?(c)", ["ac","abc"]),
 ("^.{3}$", ["abc","ab","a\nb","😀bc"]),
 ("^.$", ["😀","é"]),
 ("^[😀]$", ["😀","a"]),
 ("^\\x{1F600}$", ["😀","a"]),
 ("(a*)*b", ["aab","b"]),
 ("(a|b)*c", ["abc","ab"]),
 ("(?:a|b)*+c", ["abc","c"]),
 ("a|", ["b"]),
 ("(?:)", ["b"]),
 ("^a\\Z", ["a\n"]),
 ("a(?=b)b", ["ab"]),
 ("(?<=^a)b", ["ab","cab"]),
 ("(?<!^a)b", ["ab","cab"]),
 ("(?<=\\d)x", ["1x","٣x","ax"]),
 ("a{0}b", ["b","ab"]),
 ("a{2,3}?b", ["aab","aaab","ab"]),
 ("é", ["é","e"]),
 ("^[é-ü]+$", ["éü","a"]),
 ("\\p{L}+\\d", ["aé1","1"]),
 ("^\\p{Alpha}+\\p{Digit}+$", ["ab12","é1"]),
 ("a#b", ["a#b"]),
 ("a b", ["a b","ab"]),
 ("\\#", ["#"]),
 ("\\ ", [" "]),
 ("\\/", ["/"]),
 ("\\-", ["-"]),
 ("a}b", ["a}b"]),
 ("a]b", ["a]b"]),
 ("^\\x41\\x{42}\\u0043", ["ABC"]),
 ("\\0", ["a"]),
 ("\\01", ["\u0001"]),
 ("\\h", [" "]),
 ("\\v", ["\n"]),
 ("\\R", ["\n"]),
 ("\\X", ["a"]),
 ("\\G", ["a"]),
 ("\\cA", ["\u0001"]),
 ("(?m)^b", ["a\nb","ab"]),
 ("(?m)a$", ["a\nb","ab"]),
 ("(?x) a b", ["ab"]),
 ("(?d)a.b", ["a\rb"]),
 ("(?u)(?i)é", ["É","é"]),
 ("(?U)\\w", ["é"]),
 ("\\p{IsLatin}", ["a"]),
 ("\\p{InGreek}", ["α"]),
 ("\\p{javaLowerCase}", ["a"]),
 ("\\p{IsAlphabetic}", ["a"]),
 ("\\p{L}\\p{N}", ["a1"]),
 ("\\p{Foo}", ["a"]),
 ("\\p{Lu", ["a"]),
 ("a**", ["a"]),
 ("a+*", ["a"]),
 ("*a", ["a"]),
 ("+a", ["a"]),
 ("?a", ["a"]),
 ("a{", ["a{"]),
 ("a{1", ["a"]),
 ("a{,2}", ["a"]),
 ("a{2,1}", ["a"]),
 ("{1}a", ["a"]),
 ("(", ["a"]),
 (")", ["a"]),
 ("(a", ["a"]),
 ("a)", ["a"]),
 ("[a", ["a"]),
 ("[]a]", ["a","]"]),
 ("[^]a]", ["a","]"]),
 ("[z-a]", ["a"]),
 ("\\y", ["a"]),
 ("\\C", ["a"]),
 ("\\", ["a"]),
 ("(?P<n>a)", ["a"]),
 ("(?<n_x>a)", ["a"]),
 ("(?<1a>a)", ["a"]),
 ("(?<n>a)(?<n>b)", ["ab"]),
 ("(?'n'a)", ["a"]),
 ("(?#comment)a", ["a"]),
 ("(?q)a", ["a"]),
 ("(?)a", ["a"]),
 ("(?i", ["a"]),
 ("(?<=a", ["a"]),
 ("\\k<n>", ["a"]),
 ("(?<n>a)\\k<m>", ["a"]),
 ("(a)\\2", ["aa"]),
 ("\\1(a)", ["aa"]),
 ("(a\\1)", ["aa"]),
 ("(?<n>a\\k<n>)", ["aa"]),
 ("(?<n>a)\\1", ["aa"]),
 ("(a)(?<n>b)\\1", ["aba"]),
 ("(?<n>a)(b)\\2", ["abb"]),
 ("\\u12", ["a"]),
 ("\\x1", ["a"]),
 ("\\x{110000}", ["a"]),
 ("\\ud83d\\ude00", ["😀"]),
 ("[\\ud83d]", ["a"]),
 ("(?<=(a)\\1)b", ["aab"]),
 ("(?i)(a)\\1", ["aA","aa"]),
 ("(?i)\\p{Lu}", ["a","A"]),
 ("(?i)\\p{Lower}", ["A","a"]),
 ("^(?:a|b){2}+c", ["abc","ab"]),
 ("[a-c]-[x-z]", ["b-y"]),
 ("[a-c-e]", ["d","-"]),
 ("[\\d-z]", ["-","z"]),
 ("[a&b]", ["&","a"]),
 ("[a&&]", ["a"]),
 ("[[a]]", ["a"]),
 ("[a[]]", ["a"]),
 ("[a-[b]]", ["a"]),
 ("^(?=a)a", ["a"]),
 ("(?=a)*", ["a"]),
 ("^*", ["a"]),
 ("$*", ["a"]),
 ("\\b*", ["a"]),
 ("(?:a|b|)*c", ["c"]),
 ("(?i:\\p{Lu})", ["a"]),
 ("^[\\p{Lu}-z]", ["a"]),
 ("\\Q\\E", ["a"]),
 ("\\Qa\\Eb", ["ab"]),
 ("a\\E", ["a"]),
 ("(?i)\\Qk\\E", ["K","\u212a"]),
 ("\\N{LATIN SMALL LETTER A}", ["a"]),
]


def main():
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("rlike-corpus")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    out = []
    for pat, subs in cases:
        for s in subs:
            try:
                r = spark.sql("SELECT ? RLIKE ?", args=[s, pat]).collect()[0][0]
                res = {"spark": r}
            except Exception as e:  # PatternSyntaxException and friends
                res = {"spark": "error", "msg": " ".join(str(e).split(chr(10))[0].split())[:160]}
            out.append({"p": pat, "s": s, **res})
    dest = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "internal", "predicate", "testdata", "rlike_corpus.json")
    with open(dest, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=0)
        f.write(chr(10))
    print("wrote", len(out), "pairs to", os.path.normpath(dest))
    spark.stop()


if __name__ == "__main__":
    main()
