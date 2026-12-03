package hopsfsmount

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestListingAttrsDuration(t *testing.T) {
	for _, secs := range []int{60, 5, 0} {
		t.Run(fmt.Sprintf("%d accepted", secs), func(t *testing.T) {
			d, err := listingAttrsDuration(secs, true, 5)
			assert.Nil(t, err)
			assert.Equal(t, time.Duration(secs)*time.Second, d)
		})
	}
	t.Run("default", func(t *testing.T) {
		d, err := listingAttrsDuration(60, false, 5)
		assert.Nil(t, err)
		assert.Equal(t, 60*time.Second, d)
	})
	// -cacheAttrsTimeSecs 0 turned all attribute caching off before the
	// listing had a window of its own, and still does unless that is given.
	t.Run("cacheAttrsTimeSecs 0 keeps no listing attributes", func(t *testing.T) {
		d, err := listingAttrsDuration(60, false, 0)
		assert.Nil(t, err)
		assert.Equal(t, time.Duration(0), d)
	})
	t.Run("cacheAttrsTimeSecs 0 with cacheListingAttrsSecs given", func(t *testing.T) {
		d, err := listingAttrsDuration(60, true, 0)
		assert.Nil(t, err)
		assert.Equal(t, 60*time.Second, d)
	})
	t.Run("negative rejected", func(t *testing.T) {
		_, err := listingAttrsDuration(-1, true, 5)
		assert.EqualError(t, err, "cacheListingAttrsSecs can not be negative")
	})
}
