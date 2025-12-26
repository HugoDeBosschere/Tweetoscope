
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import tweetoscope.tweetsFilter.SizeTweetFilter;
import com.twitter.clientlib.model.Tweet;

class SizeTweetFilterTest {

    private SizeTweetFilter sizeTweetFilter;
    private Tweet testTweet;


    @Test
    void testFiltersout(){
        this.sizeTweetFilter = new SizeTweetFilter(10);
        this.testTweet = new Tweet();
        testTweet.setText("I love chocolate");

        assertFalse(this.sizeTweetFilter.match(testTweet));

    }

    @Test 
    void testFilterin(){
        this.sizeTweetFilter = new SizeTweetFilter(10);
        this.testTweet = new Tweet();
        testTweet.setText("Me gusta mucho pero mucho pero cuando digo mucho es que realmente me gusta mucho el chocolate");
        assertTrue(this.sizeTweetFilter.match(testTweet));
    }

    //Ces tests doivent échouer 
    /*
    @Test 
    void testFilterinfailed(){
        this.sizeTweetFilter = new SizeTweetFilter(30);
        this.testTweet = new Tweet();
        testTweet.setText("Me gusta mucho pero mucho pero cuando digo mucho es que realmente me gusta mucho el chocolate");
        assertTrue(this.sizeTweetFilter.match(testTweet));
    }

    @Test
    void testFiltersoutfailed(){
        this.sizeTweetFilter = new SizeTweetFilter(2);
        this.testTweet = new Tweet();
        testTweet.setText("I love chocolate");

        assertFalse(this.sizeTweetFilter.match(testTweet));

    }
    */

    @Test 
    void emptyFilter(){
        this.sizeTweetFilter = new SizeTweetFilter(0);
        this.testTweet = new Tweet();
        testTweet.setText("");
        assertTrue(this.sizeTweetFilter.match(testTweet));
    }
}