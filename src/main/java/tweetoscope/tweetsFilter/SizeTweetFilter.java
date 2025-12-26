package tweetoscope.tweetsFilter;

import com.twitter.clientlib.model.Tweet;

public class SizeTweetFilter extends TweetFilter {
    /*
     * SizeTweetFilter filters the tweets that have a length above a certain
     * threshold called size.
     */
    protected int size;

    public SizeTweetFilter(int size) {
        this.size = size;
    }

    @Override
    public boolean match(Tweet tweet) {
        if (tweet == null || tweet.getText() == null) {
            return false;
        }
        String tweetText = tweet.getText();
        String[] words = tweetText.split("\\s+");

        int wordCount = words.length;
        if (wordCount == 1 && words[0].isEmpty()) {
            wordCount = 0;
        }

        return wordCount >= size;
    }
}
