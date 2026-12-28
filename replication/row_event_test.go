package replication

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
)

func TestDecodeDecimal(t *testing.T) {
	// _PLACEHOLDER_ := 0
	testcases := []struct {
		Data        []byte
		Precision   int
		Decimals    int
		Expected    string
		ExpectedPos int
		ExpectedErr error
	}{
		// These are cases from the mysql test cases
		/*
			-- Generated with gentestsql.go --
			DROP TABLE IF EXISTS decodedecimal;
			CREATE TABLE decodedecimal (
			    id     int(11) not null auto_increment,
			    v4_2 decimal(4,2),
			    v5_0 decimal(5,0),
			    v7_3 decimal(7,3),
			    v10_2 decimal(10,2),
			    v10_3 decimal(10,3),
			    v13_2 decimal(13,2),
			    v15_14 decimal(15,14),
			    v20_10 decimal(20,10),
			    v30_5 decimal(30,5),
			    v30_20 decimal(30,20),
			    v30_25 decimal(30,25),
			    prec   int(11),
			    scale  int(11),
			    PRIMARY KEY(id)
			) engine=InnoDB;
			INSERT INTO decodedecimal (v4_2,v5_0,v7_3,v10_2,v10_3,v13_2,v15_14,v20_10,v30_5,v30_20,v30_25,prec,scale) VALUES
			("-10.55","-10.55","-10.55","-10.55","-10.55","-10.55","-10.55","-10.55","-10.55","-10.55","-10.55",4,2),
			("0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345","0.0123456789012345678912345",30,25),
			("12345","12345","12345","12345","12345","12345","12345","12345","12345","12345","12345",5,0),
			("12345","12345","12345","12345","12345","12345","12345","12345","12345","12345","12345",10,3),
			("123.45","123.45","123.45","123.45","123.45","123.45","123.45","123.45","123.45","123.45","123.45",10,3),
			("-123.45","-123.45","-123.45","-123.45","-123.45","-123.45","-123.45","-123.45","-123.45","-123.45","-123.45",20,10),
			(".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",15,14),
			(".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",".00012345000098765",22,20),
			(".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",".12345000098765",30,20),
			("-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765","-.000000012345000098765",30,20),
			("1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5","1234500009876.5",30,5),
			("111111111.11","111111111.11","111111111.11","111111111.11","111111111.11","111111111.11","111111111.11","111111111.11","111111111.11","111111111.11","111111111.11",10,2),
			("000000000.01","000000000.01","000000000.01","000000000.01","000000000.01","000000000.01","000000000.01","000000000.01","000000000.01","000000000.01","000000000.01",7,3),
			("123.4","123.4","123.4","123.4","123.4","123.4","123.4","123.4","123.4","123.4","123.4",10,2),
			("-562.58","-562.58","-562.58","-562.58","-562.58","-562.58","-562.58","-562.58","-562.58","-562.58","-562.58",13,2),
			("-3699.01","-3699.01","-3699.01","-3699.01","-3699.01","-3699.01","-3699.01","-3699.01","-3699.01","-3699.01","-3699.01",13,2),
			("-1948.14","-1948.14","-1948.14","-1948.14","-1948.14","-1948.14","-1948.14","-1948.14","-1948.14","-1948.14","-1948.14",13,2)
			;
			select * from decodedecimal;
			+----+--------+-------+-----------+-------------+-------------+----------------+-------------------+-----------------------+---------------------+---------------------------------+---------------------------------+------+-------+
			| id | v4_2   | v5_0  | v7_3      | v10_2       | v10_3       | v13_2          | v15_14            | v20_10                | v30_5               | v30_20                          | v30_25                          | prec | scale |
			+----+--------+-------+-----------+-------------+-------------+----------------+-------------------+-----------------------+---------------------+---------------------------------+---------------------------------+------+-------+
			|  1 | -10.55 |   -11 |   -10.550 |      -10.55 |     -10.550 |         -10.55 | -9.99999999999999 |        -10.5500000000 |           -10.55000 |        -10.55000000000000000000 |   -10.5500000000000000000000000 |    4 |     2 |
			|  2 |   0.01 |     0 |     0.012 |        0.01 |       0.012 |           0.01 |  0.01234567890123 |          0.0123456789 |             0.01235 |          0.01234567890123456789 |     0.0123456789012345678912345 |   30 |    25 |
			|  3 |  99.99 | 12345 |  9999.999 |    12345.00 |   12345.000 |       12345.00 |  9.99999999999999 |      12345.0000000000 |         12345.00000 |      12345.00000000000000000000 | 12345.0000000000000000000000000 |    5 |     0 |
			|  4 |  99.99 | 12345 |  9999.999 |    12345.00 |   12345.000 |       12345.00 |  9.99999999999999 |      12345.0000000000 |         12345.00000 |      12345.00000000000000000000 | 12345.0000000000000000000000000 |   10 |     3 |
			|  5 |  99.99 |   123 |   123.450 |      123.45 |     123.450 |         123.45 |  9.99999999999999 |        123.4500000000 |           123.45000 |        123.45000000000000000000 |   123.4500000000000000000000000 |   10 |     3 |
			|  6 | -99.99 |  -123 |  -123.450 |     -123.45 |    -123.450 |        -123.45 | -9.99999999999999 |       -123.4500000000 |          -123.45000 |       -123.45000000000000000000 |  -123.4500000000000000000000000 |   20 |    10 |
			|  7 |   0.00 |     0 |     0.000 |        0.00 |       0.000 |           0.00 |  0.00012345000099 |          0.0001234500 |             0.00012 |          0.00012345000098765000 |     0.0001234500009876500000000 |   15 |    14 |
			|  8 |   0.00 |     0 |     0.000 |        0.00 |       0.000 |           0.00 |  0.00012345000099 |          0.0001234500 |             0.00012 |          0.00012345000098765000 |     0.0001234500009876500000000 |   22 |    20 |
			|  9 |   0.12 |     0 |     0.123 |        0.12 |       0.123 |           0.12 |  0.12345000098765 |          0.1234500010 |             0.12345 |          0.12345000098765000000 |     0.1234500009876500000000000 |   30 |    20 |
			| 10 |   0.00 |     0 |     0.000 |        0.00 |       0.000 |           0.00 | -0.00000001234500 |         -0.0000000123 |             0.00000 |         -0.00000001234500009877 |    -0.0000000123450000987650000 |   30 |    20 |
			| 11 |  99.99 | 99999 |  9999.999 | 99999999.99 | 9999999.999 | 99999999999.99 |  9.99999999999999 | 9999999999.9999999999 | 1234500009876.50000 | 9999999999.99999999999999999999 | 99999.9999999999999999999999999 |   30 |     5 |
			| 12 |  99.99 | 99999 |  9999.999 | 99999999.99 | 9999999.999 |   111111111.11 |  9.99999999999999 |  111111111.1100000000 |     111111111.11000 |  111111111.11000000000000000000 | 99999.9999999999999999999999999 |   10 |     2 |
			| 13 |   0.01 |     0 |     0.010 |        0.01 |       0.010 |           0.01 |  0.01000000000000 |          0.0100000000 |             0.01000 |          0.01000000000000000000 |     0.0100000000000000000000000 |    7 |     3 |
			| 14 |  99.99 |   123 |   123.400 |      123.40 |     123.400 |         123.40 |  9.99999999999999 |        123.4000000000 |           123.40000 |        123.40000000000000000000 |   123.4000000000000000000000000 |   10 |     2 |
			| 15 | -99.99 |  -563 |  -562.580 |     -562.58 |    -562.580 |        -562.58 | -9.99999999999999 |       -562.5800000000 |          -562.58000 |       -562.58000000000000000000 |  -562.5800000000000000000000000 |   13 |     2 |
			| 16 | -99.99 | -3699 | -3699.010 |    -3699.01 |   -3699.010 |       -3699.01 | -9.99999999999999 |      -3699.0100000000 |         -3699.01000 |      -3699.01000000000000000000 | -3699.0100000000000000000000000 |   13 |     2 |
			| 17 | -99.99 | -1948 | -1948.140 |    -1948.14 |   -1948.140 |       -1948.14 | -9.99999999999999 |      -1948.1400000000 |         -1948.14000 |      -1948.14000000000000000000 | -1948.1400000000000000000000000 |   13 |     2 |
			+----+--------+-------+-----------+-------------+-------------+----------------+-------------------+-----------------------+---------------------+---------------------------------+---------------------------------+------+-------+
		*/
		{[]byte{117, 200, 127, 255}, 4, 2, "-10.55", 2, nil},
		{[]byte{127, 255, 244, 127, 245}, 5, 0, "-11", 3, nil},
		{[]byte{127, 245, 253, 217, 127, 255}, 7, 3, "-10.550", 4, nil},
		{[]byte{127, 255, 255, 245, 200, 127, 255}, 10, 2, "-10.55", 5, nil},
		{[]byte{127, 255, 255, 245, 253, 217, 127, 255}, 10, 3, "-10.550", 6, nil},
		{[]byte{127, 255, 255, 255, 245, 200, 118, 196}, 13, 2, "-10.55", 6, nil},
		{[]byte{118, 196, 101, 54, 0, 254, 121, 96, 127, 255}, 15, 14, "-9.99999999999999", 8, nil},
		{[]byte{127, 255, 255, 255, 245, 223, 55, 170, 127, 255, 127, 255}, 20, 10, "-10.5500000000", 10, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 245, 255, 41, 39, 127, 255}, 30, 5, "-10.55000", 15, nil},
		{[]byte{127, 255, 255, 255, 245, 223, 55, 170, 127, 255, 255, 255, 255, 255, 127, 255}, 30, 20, "-10.55000000000000000000", 14, nil},
		{[]byte{127, 255, 245, 223, 55, 170, 127, 255, 255, 255, 255, 255, 255, 255, 255, 4, 0}, 30, 25, "-10.5500000000000000000000000", 15, nil},
		{[]byte{128, 1, 128, 0}, 4, 2, "0.01", 2, nil},
		{[]byte{128, 0, 0, 128, 0}, 5, 0, "0", 3, nil},
		{[]byte{128, 0, 0, 12, 128, 0}, 7, 3, "0.012", 4, nil},
		{[]byte{128, 0, 0, 0, 1, 128, 0}, 10, 2, "0.01", 5, nil},
		{[]byte{128, 0, 0, 0, 0, 12, 128, 0}, 10, 3, "0.012", 6, nil},
		{[]byte{128, 0, 0, 0, 0, 1, 128, 0}, 13, 2, "0.01", 6, nil},
		{[]byte{128, 0, 188, 97, 78, 1, 96, 11, 128, 0}, 15, 14, "0.01234567890123", 8, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 188, 97, 78, 9, 128, 0}, 20, 10, "0.0123456789", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 211, 128, 0}, 30, 5, "0.01235", 15, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 188, 97, 78, 53, 183, 191, 135, 89, 128, 0}, 30, 20, "0.01234567890123456789", 14, nil},
		{[]byte{128, 0, 0, 0, 188, 97, 78, 53, 183, 191, 135, 0, 135, 253, 217, 30, 0}, 30, 25, "0.0123456789012345678912345", 15, nil},
		{[]byte{227, 99, 128, 48}, 4, 2, "99.99", 2, nil},
		{[]byte{128, 48, 57, 167, 15}, 5, 0, "12345", 3, nil},
		{[]byte{167, 15, 3, 231, 128, 0}, 7, 3, "9999.999", 4, nil},
		{[]byte{128, 0, 48, 57, 0, 128, 0}, 10, 2, "12345.00", 5, nil},
		{[]byte{128, 0, 48, 57, 0, 0, 128, 0}, 10, 3, "12345.000", 6, nil},
		{[]byte{128, 0, 0, 48, 57, 0, 137, 59}, 13, 2, "12345.00", 6, nil},
		{[]byte{137, 59, 154, 201, 255, 1, 134, 159, 128, 0}, 15, 14, "9.99999999999999", 8, nil},
		{[]byte{128, 0, 0, 48, 57, 0, 0, 0, 0, 0, 128, 0}, 20, 10, "12345.0000000000", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 48, 57, 0, 0, 0, 128, 0}, 30, 5, "12345.00000", 15, nil},
		{[]byte{128, 0, 0, 48, 57, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 48}, 30, 20, "12345.00000000000000000000", 14, nil},
		{[]byte{128, 48, 57, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5, 0}, 30, 25, "12345.0000000000000000000000000", 15, nil},
		{[]byte{227, 99, 128, 48}, 4, 2, "99.99", 2, nil},
		{[]byte{128, 48, 57, 167, 15}, 5, 0, "12345", 3, nil},
		{[]byte{167, 15, 3, 231, 128, 0}, 7, 3, "9999.999", 4, nil},
		{[]byte{128, 0, 48, 57, 0, 128, 0}, 10, 2, "12345.00", 5, nil},
		{[]byte{128, 0, 48, 57, 0, 0, 128, 0}, 10, 3, "12345.000", 6, nil},
		{[]byte{128, 0, 0, 48, 57, 0, 137, 59}, 13, 2, "12345.00", 6, nil},
		{[]byte{137, 59, 154, 201, 255, 1, 134, 159, 128, 0}, 15, 14, "9.99999999999999", 8, nil},
		{[]byte{128, 0, 0, 48, 57, 0, 0, 0, 0, 0, 128, 0}, 20, 10, "12345.0000000000", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 48, 57, 0, 0, 0, 128, 0}, 30, 5, "12345.00000", 15, nil},
		{[]byte{128, 0, 0, 48, 57, 0, 0, 0, 0, 0, 0, 0, 0, 0, 128, 48}, 30, 20, "12345.00000000000000000000", 14, nil},
		{[]byte{128, 48, 57, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0}, 30, 25, "12345.0000000000000000000000000", 15, nil},
		{[]byte{227, 99, 128, 0}, 4, 2, "99.99", 2, nil},
		{[]byte{128, 0, 123, 128, 123}, 5, 0, "123", 3, nil},
		{[]byte{128, 123, 1, 194, 128, 0}, 7, 3, "123.450", 4, nil},
		{[]byte{128, 0, 0, 123, 45, 128, 0}, 10, 2, "123.45", 5, nil},
		{[]byte{128, 0, 0, 123, 1, 194, 128, 0}, 10, 3, "123.450", 6, nil},
		{[]byte{128, 0, 0, 0, 123, 45, 137, 59}, 13, 2, "123.45", 6, nil},
		{[]byte{137, 59, 154, 201, 255, 1, 134, 159, 128, 0}, 15, 14, "9.99999999999999", 8, nil},
		{[]byte{128, 0, 0, 0, 123, 26, 210, 116, 128, 0, 128, 0}, 20, 10, "123.4500000000", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 123, 0, 175, 200, 128, 0}, 30, 5, "123.45000", 15, nil},
		{[]byte{128, 0, 0, 0, 123, 26, 210, 116, 128, 0, 0, 0, 0, 0, 128, 0}, 30, 20, "123.45000000000000000000", 14, nil},
		{[]byte{128, 0, 123, 26, 210, 116, 128, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0}, 30, 25, "123.4500000000000000000000000", 15, nil},
		{[]byte{28, 156, 127, 255}, 4, 2, "-99.99", 2, nil},
		{[]byte{127, 255, 132, 127, 132}, 5, 0, "-123", 3, nil},
		{[]byte{127, 132, 254, 61, 127, 255}, 7, 3, "-123.450", 4, nil},
		{[]byte{127, 255, 255, 132, 210, 127, 255}, 10, 2, "-123.45", 5, nil},
		{[]byte{127, 255, 255, 132, 254, 61, 127, 255}, 10, 3, "-123.450", 6, nil},
		{[]byte{127, 255, 255, 255, 132, 210, 118, 196}, 13, 2, "-123.45", 6, nil},
		{[]byte{118, 196, 101, 54, 0, 254, 121, 96, 127, 255}, 15, 14, "-9.99999999999999", 8, nil},
		{[]byte{127, 255, 255, 255, 132, 229, 45, 139, 127, 255, 127, 255}, 20, 10, "-123.4500000000", 10, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 132, 255, 80, 55, 127, 255}, 30, 5, "-123.45000", 15, nil},
		{[]byte{127, 255, 255, 255, 132, 229, 45, 139, 127, 255, 255, 255, 255, 255, 127, 255}, 30, 20, "-123.45000000000000000000", 14, nil},
		{[]byte{127, 255, 132, 229, 45, 139, 127, 255, 255, 255, 255, 255, 255, 255, 255, 20, 0}, 30, 25, "-123.4500000000000000000000000", 15, nil},
		{[]byte{128, 0, 128, 0}, 4, 2, "0.00", 2, nil},
		{[]byte{128, 0, 0, 128, 0}, 5, 0, "0", 3, nil},
		{[]byte{128, 0, 0, 0, 128, 0}, 7, 3, "0.000", 4, nil},
		{[]byte{128, 0, 0, 0, 0, 128, 0}, 10, 2, "0.00", 5, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 128, 0}, 10, 3, "0.000", 6, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 128, 0}, 13, 2, "0.00", 6, nil},
		{[]byte{128, 0, 1, 226, 58, 0, 0, 99, 128, 0}, 15, 14, "0.00012345000099", 8, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 1, 226, 58, 0, 128, 0}, 20, 10, "0.0001234500", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 12, 128, 0}, 30, 5, "0.00012", 15, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 1, 226, 58, 0, 15, 18, 2, 0, 128, 0}, 30, 20, "0.00012345000098765000", 14, nil},
		{[]byte{128, 0, 0, 0, 1, 226, 58, 0, 15, 18, 2, 0, 0, 0, 0, 15, 0}, 30, 25, "0.0001234500009876500000000", 15, nil},
		{[]byte{128, 0, 128, 0}, 4, 2, "0.00", 2, nil},
		{[]byte{128, 0, 0, 128, 0}, 5, 0, "0", 3, nil},
		{[]byte{128, 0, 0, 0, 128, 0}, 7, 3, "0.000", 4, nil},
		{[]byte{128, 0, 0, 0, 0, 128, 0}, 10, 2, "0.00", 5, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 128, 0}, 10, 3, "0.000", 6, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 128, 0}, 13, 2, "0.00", 6, nil},
		{[]byte{128, 0, 1, 226, 58, 0, 0, 99, 128, 0}, 15, 14, "0.00012345000099", 8, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 1, 226, 58, 0, 128, 0}, 20, 10, "0.0001234500", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 12, 128, 0}, 30, 5, "0.00012", 15, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 1, 226, 58, 0, 15, 18, 2, 0, 128, 0}, 30, 20, "0.00012345000098765000", 14, nil},
		{[]byte{128, 0, 0, 0, 1, 226, 58, 0, 15, 18, 2, 0, 0, 0, 0, 22, 0}, 30, 25, "0.0001234500009876500000000", 15, nil},
		{[]byte{128, 12, 128, 0}, 4, 2, "0.12", 2, nil},
		{[]byte{128, 0, 0, 128, 0}, 5, 0, "0", 3, nil},
		{[]byte{128, 0, 0, 123, 128, 0}, 7, 3, "0.123", 4, nil},
		{[]byte{128, 0, 0, 0, 12, 128, 0}, 10, 2, "0.12", 5, nil},
		{[]byte{128, 0, 0, 0, 0, 123, 128, 0}, 10, 3, "0.123", 6, nil},
		{[]byte{128, 0, 0, 0, 0, 12, 128, 7}, 13, 2, "0.12", 6, nil},
		{[]byte{128, 7, 91, 178, 144, 1, 129, 205, 128, 0}, 15, 14, "0.12345000098765", 8, nil},
		{[]byte{128, 0, 0, 0, 0, 7, 91, 178, 145, 0, 128, 0}, 20, 10, "0.1234500010", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 48, 57, 128, 0}, 30, 5, "0.12345", 15, nil},
		{[]byte{128, 0, 0, 0, 0, 7, 91, 178, 144, 58, 222, 87, 208, 0, 128, 0}, 30, 20, "0.12345000098765000000", 14, nil},
		{[]byte{128, 0, 0, 7, 91, 178, 144, 58, 222, 87, 208, 0, 0, 0, 0, 30, 0}, 30, 25, "0.1234500009876500000000000", 15, nil},
		{[]byte{128, 0, 128, 0}, 4, 2, "0.00", 2, nil},
		{[]byte{128, 0, 0, 128, 0}, 5, 0, "0", 3, nil},
		{[]byte{128, 0, 0, 0, 128, 0}, 7, 3, "0.000", 4, nil},
		{[]byte{128, 0, 0, 0, 0, 128, 0}, 10, 2, "0.00", 5, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 128, 0}, 10, 3, "0.000", 6, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 127, 255}, 13, 2, "0.00", 6, nil},
		{[]byte{127, 255, 255, 255, 243, 255, 121, 59, 127, 255}, 15, 14, "-0.00000001234500", 8, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 243, 252, 128, 0}, 20, 10, "-0.0000000123", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 127, 255}, 30, 5, "0.00000", 15, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 243, 235, 111, 183, 93, 178, 127, 255}, 30, 20, "-0.00000001234500009877", 14, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 243, 235, 111, 183, 93, 255, 139, 69, 47, 30, 0}, 30, 25, "-0.0000000123450000987650000", 15, nil},
		{[]byte{227, 99, 129, 134}, 4, 2, "99.99", 2, nil},
		{[]byte{129, 134, 159, 167, 15}, 5, 0, "99999", 3, nil},
		{[]byte{167, 15, 3, 231, 133, 245}, 7, 3, "9999.999", 4, nil},
		{[]byte{133, 245, 224, 255, 99, 128, 152}, 10, 2, "99999999.99", 5, nil},
		{[]byte{128, 152, 150, 127, 3, 231, 227, 59}, 10, 3, "9999999.999", 6, nil},
		{[]byte{227, 59, 154, 201, 255, 99, 137, 59}, 13, 2, "99999999999.99", 6, nil},
		{[]byte{137, 59, 154, 201, 255, 1, 134, 159, 137, 59}, 15, 14, "9.99999999999999", 8, nil},
		{[]byte{137, 59, 154, 201, 255, 59, 154, 201, 255, 9, 128, 0}, 20, 10, "9999999999.9999999999", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 4, 210, 29, 205, 139, 148, 0, 195, 80, 137, 59}, 30, 5, "1234500009876.50000", 15, nil},
		{[]byte{137, 59, 154, 201, 255, 59, 154, 201, 255, 59, 154, 201, 255, 99, 129, 134}, 30, 20, "9999999999.99999999999999999999", 14, nil},
		{[]byte{129, 134, 159, 59, 154, 201, 255, 59, 154, 201, 255, 0, 152, 150, 127, 30, 0}, 30, 25, "99999.9999999999999999999999999", 15, nil},
		{[]byte{227, 99, 129, 134}, 4, 2, "99.99", 2, nil},
		{[]byte{129, 134, 159, 167, 15}, 5, 0, "99999", 3, nil},
		{[]byte{167, 15, 3, 231, 133, 245}, 7, 3, "9999.999", 4, nil},
		{[]byte{133, 245, 224, 255, 99, 128, 152}, 10, 2, "99999999.99", 5, nil},
		{[]byte{128, 152, 150, 127, 3, 231, 128, 6}, 10, 3, "9999999.999", 6, nil},
		{[]byte{128, 6, 159, 107, 199, 11, 137, 59}, 13, 2, "111111111.11", 6, nil},
		{[]byte{137, 59, 154, 201, 255, 1, 134, 159, 128, 6}, 15, 14, "9.99999999999999", 8, nil},
		{[]byte{128, 6, 159, 107, 199, 6, 142, 119, 128, 0, 128, 0}, 20, 10, "111111111.1100000000", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 6, 159, 107, 199, 0, 42, 248, 128, 6}, 30, 5, "111111111.11000", 15, nil},
		{[]byte{128, 6, 159, 107, 199, 6, 142, 119, 128, 0, 0, 0, 0, 0, 129, 134}, 30, 20, "111111111.11000000000000000000", 14, nil},
		{[]byte{129, 134, 159, 59, 154, 201, 255, 59, 154, 201, 255, 0, 152, 150, 127, 10, 0}, 30, 25, "99999.9999999999999999999999999", 15, nil},
		{[]byte{128, 1, 128, 0}, 4, 2, "0.01", 2, nil},
		{[]byte{128, 0, 0, 128, 0}, 5, 0, "0", 3, nil},
		{[]byte{128, 0, 0, 10, 128, 0}, 7, 3, "0.010", 4, nil},
		{[]byte{128, 0, 0, 0, 1, 128, 0}, 10, 2, "0.01", 5, nil},
		{[]byte{128, 0, 0, 0, 0, 10, 128, 0}, 10, 3, "0.010", 6, nil},
		{[]byte{128, 0, 0, 0, 0, 1, 128, 0}, 13, 2, "0.01", 6, nil},
		{[]byte{128, 0, 152, 150, 128, 0, 0, 0, 128, 0}, 15, 14, "0.01000000000000", 8, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 152, 150, 128, 0, 128, 0}, 20, 10, "0.0100000000", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 232, 128, 0}, 30, 5, "0.01000", 15, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 152, 150, 128, 0, 0, 0, 0, 0, 128, 0}, 30, 20, "0.01000000000000000000", 14, nil},
		{[]byte{128, 0, 0, 0, 152, 150, 128, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0}, 30, 25, "0.0100000000000000000000000", 15, nil},
		{[]byte{227, 99, 128, 0}, 4, 2, "99.99", 2, nil},
		{[]byte{128, 0, 123, 128, 123}, 5, 0, "123", 3, nil},
		{[]byte{128, 123, 1, 144, 128, 0}, 7, 3, "123.400", 4, nil},
		{[]byte{128, 0, 0, 123, 40, 128, 0}, 10, 2, "123.40", 5, nil},
		{[]byte{128, 0, 0, 123, 1, 144, 128, 0}, 10, 3, "123.400", 6, nil},
		{[]byte{128, 0, 0, 0, 123, 40, 137, 59}, 13, 2, "123.40", 6, nil},
		{[]byte{137, 59, 154, 201, 255, 1, 134, 159, 128, 0}, 15, 14, "9.99999999999999", 8, nil},
		{[]byte{128, 0, 0, 0, 123, 23, 215, 132, 0, 0, 128, 0}, 20, 10, "123.4000000000", 10, nil},
		{[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 123, 0, 156, 64, 128, 0}, 30, 5, "123.40000", 15, nil},
		{[]byte{128, 0, 0, 0, 123, 23, 215, 132, 0, 0, 0, 0, 0, 0, 128, 0}, 30, 20, "123.40000000000000000000", 14, nil},
		{[]byte{128, 0, 123, 23, 215, 132, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0}, 30, 25, "123.4000000000000000000000000", 15, nil},
		{[]byte{28, 156, 127, 253}, 4, 2, "-99.99", 2, nil},
		{[]byte{127, 253, 204, 125, 205}, 5, 0, "-563", 3, nil},
		{[]byte{125, 205, 253, 187, 127, 255}, 7, 3, "-562.580", 4, nil},
		{[]byte{127, 255, 253, 205, 197, 127, 255}, 10, 2, "-562.58", 5, nil},
		{[]byte{127, 255, 253, 205, 253, 187, 127, 255}, 10, 3, "-562.580", 6, nil},
		{[]byte{127, 255, 255, 253, 205, 197, 118, 196}, 13, 2, "-562.58", 6, nil},
		{[]byte{118, 196, 101, 54, 0, 254, 121, 96, 127, 255}, 15, 14, "-9.99999999999999", 8, nil},
		{[]byte{127, 255, 255, 253, 205, 221, 109, 230, 255, 255, 127, 255}, 20, 10, "-562.5800000000", 10, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 255, 255, 253, 205, 255, 29, 111, 127, 255}, 30, 5, "-562.58000", 15, nil},
		{[]byte{127, 255, 255, 253, 205, 221, 109, 230, 255, 255, 255, 255, 255, 255, 127, 253}, 30, 20, "-562.58000000000000000000", 14, nil},
		{[]byte{127, 253, 205, 221, 109, 230, 255, 255, 255, 255, 255, 255, 255, 255, 255, 13, 0}, 30, 25, "-562.5800000000000000000000000", 15, nil},
		{[]byte{28, 156, 127, 241}, 4, 2, "-99.99", 2, nil},
		{[]byte{127, 241, 140, 113, 140}, 5, 0, "-3699", 3, nil},
		{[]byte{113, 140, 255, 245, 127, 255}, 7, 3, "-3699.010", 4, nil},
		{[]byte{127, 255, 241, 140, 254, 127, 255}, 10, 2, "-3699.01", 5, nil},
		{[]byte{127, 255, 241, 140, 255, 245, 127, 255}, 10, 3, "-3699.010", 6, nil},
		{[]byte{127, 255, 255, 241, 140, 254, 118, 196}, 13, 2, "-3699.01", 6, nil},
		{[]byte{118, 196, 101, 54, 0, 254, 121, 96, 127, 255}, 15, 14, "-9.99999999999999", 8, nil},
		{[]byte{127, 255, 255, 241, 140, 255, 103, 105, 127, 255, 127, 255}, 20, 10, "-3699.0100000000", 10, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 255, 255, 241, 140, 255, 252, 23, 127, 255}, 30, 5, "-3699.01000", 15, nil},
		{[]byte{127, 255, 255, 241, 140, 255, 103, 105, 127, 255, 255, 255, 255, 255, 127, 241}, 30, 20, "-3699.01000000000000000000", 14, nil},
		{[]byte{127, 241, 140, 255, 103, 105, 127, 255, 255, 255, 255, 255, 255, 255, 255, 13, 0}, 30, 25, "-3699.0100000000000000000000000", 15, nil},
		{[]byte{28, 156, 127, 248}, 4, 2, "-99.99", 2, nil},
		{[]byte{127, 248, 99, 120, 99}, 5, 0, "-1948", 3, nil},
		{[]byte{120, 99, 255, 115, 127, 255}, 7, 3, "-1948.140", 4, nil},
		{[]byte{127, 255, 248, 99, 241, 127, 255}, 10, 2, "-1948.14", 5, nil},
		{[]byte{127, 255, 248, 99, 255, 115, 127, 255}, 10, 3, "-1948.140", 6, nil},
		{[]byte{127, 255, 255, 248, 99, 241, 118, 196}, 13, 2, "-1948.14", 6, nil},
		{[]byte{118, 196, 101, 54, 0, 254, 121, 96, 127, 255}, 15, 14, "-9.99999999999999", 8, nil},
		{[]byte{127, 255, 255, 248, 99, 247, 167, 196, 255, 255, 127, 255}, 20, 10, "-1948.1400000000", 10, nil},
		{[]byte{127, 255, 255, 255, 255, 255, 255, 255, 255, 255, 248, 99, 255, 201, 79, 127, 255}, 30, 5, "-1948.14000", 15, nil},
		{[]byte{127, 255, 255, 248, 99, 247, 167, 196, 255, 255, 255, 255, 255, 255, 127, 248}, 30, 20, "-1948.14000000000000000000", 14, nil},
		{[]byte{127, 248, 99, 247, 167, 196, 255, 255, 255, 255, 255, 255, 255, 255, 255, 13, 0}, 30, 25, "-1948.1400000000000000000000000", 15, nil},
	}
	for _, tc := range testcases {
		value, pos, err := decodeDecimal(tc.Data, tc.Precision, tc.Decimals, false)
		require.Equal(t, tc.Expected, value.(string))
		require.Equal(t, tc.ExpectedPos, pos)
		require.Equal(t, tc.ExpectedErr, err)

		value, pos, err = decodeDecimal(tc.Data, tc.Precision, tc.Decimals, true)
		expectedDecimal, _ := decimal.NewFromString(tc.Expected)
		require.True(t, expectedDecimal.Equal(value.(decimal.Decimal)))
		require.Equal(t, tc.ExpectedPos, pos)
		require.Equal(t, tc.ExpectedErr, err)
	}
}

func TestDecodeDecimalInvalidDigits(t *testing.T) {
	for _, tc := range []struct {
		data                []byte
		precision, decimals int
	}{
		// 4 bytes hold 9 digits, but these hold 1000000000.
		{[]byte{0xbb, 0x9a, 0xca, 0x00}, 9, 0},
		{[]byte{0x81, 0x3b, 0x9a, 0xca, 0x00}, 10, 0},
		{[]byte{0x81, 0x3b, 0x9a, 0xca, 0x00}, 10, 9},
	} {
		_, _, err := decodeDecimal(tc.data, tc.precision, tc.decimals, false)
		require.ErrorContains(t, err, "invalid decimal", "DECIMAL(%d,%d)", tc.precision, tc.decimals)
	}
}

// A value that is longer than the event must not read what follows the event
// in its buffer, such as the checksum.
func TestDecodeDataValuePastEnd(t *testing.T) {
	for _, tp := range []byte{mysql.MYSQL_TYPE_BLOB, mysql.MYSQL_TYPE_JSON} {
		// One row with one column: the NULL bitmap, a length of 3, 3 bytes.
		row := []byte{0x00, 0x03, 0x00, 0x00, 0x00, JSONB_INT16, 0x01, 0x00}
		for n := 1; n <= len(row); n++ {
			e := &RowsEvent{
				eventType:     WRITE_ROWS_EVENTv2,
				Table:         &TableMapEvent{ColumnType: []byte{tp}, ColumnMeta: []uint16{4}},
				ColumnCount:   1,
				ColumnBitmap1: []byte{0x01},
			}
			err := e.DecodeData(0, row[:n])
			if n < len(row) {
				require.Error(t, err, "type %d, %d bytes", tp, n)
			} else {
				require.NoError(t, err)
			}
		}
	}
}

func TestLastNull(t *testing.T) {
	// Table format:
	// desc funnytable;
	// +-------+------------+------+-----+---------+-------+
	// | Field | Type       | Null | Key | Default | Extra |
	// +-------+------------+------+-----+---------+-------+
	// | value | tinyint(4) | YES  |     | NULL    |       |
	// +-------+------------+------+-----+---------+-------+

	// insert into funnytable values (1), (2), (null);
	// insert into funnytable values (1), (null), (2);
	// all must get 3 rows

	tableMapEventData := []byte("\xd3\x01\x00\x00\x00\x00\x01\x00\x04test\x00\nfunnytable\x00\x01\x01\x00\x01")

	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	tbls := [][]byte{
		[]byte("\xd3\x01\x00\x00\x00\x00\x01\x00\x02\x00\x01\xff\xfe\x01\xff\xfe\x02"),
		[]byte("\xd3\x01\x00\x00\x00\x00\x01\x00\x02\x00\x01\xff\xfe\x01\xfe\x02\xff"),
	}

	for _, tbl := range tbls {
		rows.Rows = nil
		err = rows.Decode(tbl)
		require.NoError(t, err)
		require.Len(t, rows.Rows, 3)
	}
}

func TestParseRowPanic(t *testing.T) {
	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	tableMapEvent.TableID = 1810
	tableMapEvent.ColumnType = []byte{3, 15, 15, 15, 9, 15, 15, 252, 3, 3, 3, 15, 3, 3, 3, 15, 3, 15, 1, 15, 3, 1, 252, 15, 15, 15}
	tableMapEvent.ColumnMeta = []uint16{0, 108, 60, 765, 0, 765, 765, 4, 0, 0, 0, 765, 0, 0, 0, 3, 0, 3, 0, 765, 0, 0, 2, 108, 108, 108}

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	data := []byte{18, 7, 0, 0, 0, 0, 1, 0, 2, 0, 26, 1, 1, 16, 252, 248, 142, 63, 0, 0, 13, 0, 0, 0, 13, 0, 0, 0}

	err := rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, int32(16270), rows.Rows[0][0])
}

func TestParseJson(t *testing.T) {
	// Table format:
	// mysql> desc t10;
	// +-------+---------------+------+-----+---------+-------+
	// | Field | Type          | Null | Key | Default | Extra |
	// +-------+---------------+------+-----+---------+-------+
	// | c1    | json          | YES  |     | NULL    |       |
	// | c2    | decimal(10,0) | YES  |     | NULL    |       |
	// +-------+---------------+------+-----+---------+-------+

	// CREATE TABLE `t10` (
	//   `c1` json DEFAULT NULL,
	//   `c2` decimal(10,0)
	// ) ENGINE=InnoDB DEFAULT CHARSET=utf8;

	//nolint:misspell
	// INSERT INTO `t10` (`c2`) VALUES (1);
	// INSERT INTO `t10` (`c1`, `c2`) VALUES ('{"key1": "value1", "key2": "value2"}', 1);
	// test json deserialization
	// INSERT INTO `t10`(`c1`,`c2`) VALUES ('{"text":"Lorem ipsum dolor sit amet, consectetuer adipiscing elit. Aenean commodo ligula eget dolor. Aenean massa. Cum sociis natoque penatibus et magnis dis parturient montes, nascetur ridiculus mus. Donec quam felis, ultricies nec, pellentesque eu, pretium quis, sem. Nulla consequat massa quis enim. Donec pede justo, fringilla vel, aliquet nec, vulputate eget, arcu. In enim justo, rhoncus ut, imperdiet a, venenatis vitae, justo. Nullam dictum felis eu pede mollis pretium. Integer tincidunt. Cras dapibus. Vivamus elementum semper nisi. Aenean vulputate eleifend tellus. Aenean leo ligula, porttitor eu, consequat vitae, eleifend ac, enim. Aliquam lorem ante, dapibus in, viverra quis, feugiat a, tellus. Phasellus viverra nulla ut metus varius laoreet. Quisque rutrum. Aenean imperdiet. Etiam ultricies nisi vel augue. Curabitur ullamcorper ultricies nisi. Nam eget dui. Etiam rhoncus. Maecenas tempus, tellus eget condimentum rhoncus, sem quam semper libero, sit amet adipiscing sem neque sed ipsum. Nam quam nunc, blandit vel, luctus pulvinar, hendrerit id, lorem. Maecenas nec odio et ante tincidunt tempus. Donec vitae sapien ut libero venenatis faucibus. Nullam quis ante. Etiam sit amet orci eget eros faucibus tincidunt. Duis leo. Sed fringilla mauris sit amet nibh. Donec sodales sagittis magna. Sed consequat, leo eget bibendum sodales, augue velit cursus nunc, quis gravida magna mi a libero. Fusce vulputate eleifend sapien. Vestibulum purus quam, scelerisque ut, mollis sed, nonummy id, metus. Nullam accumsan lorem in dui. Cras ultricies mi eu turpis hendrerit fringilla. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; In ac dui quis mi consectetuer lacinia. Nam pretium turpis et arcu. Duis arcu tortor, suscipit eget, imperdiet nec, imperdiet iaculis, ipsum. Sed aliquam ultrices mauris. Integer ante arcu, accumsan a, consectetuer eget, posuere ut, mauris. Praesent adipiscing. Phasellus ullamcorper ipsum rutrum nunc. Nunc nonummy metus. Vestibulum volutpat pretium libero. Cras id dui. Aenean ut eros et nisl sagittis vestibulum. Nullam nulla eros, ultricies sit amet, nonummy id, imperdiet feugiat, pede. Sed lectus. Donec mollis hendrerit risus. Phasellus nec sem in justo pellentesque facilisis. Etiam imperdiet imperdiet orci. Nunc nec neque. Phasellus leo dolor, tempus non, auctor et, hendrerit quis, nisi. Curabitur ligula sapien, tincidunt non, euismod vitae, posuere imperdiet, leo. Maecenas malesuada. Praesent congue erat at massa. Sed cursus turpis vitae tortor. Donec posuere vulputate arcu. Phasellus accumsan cursus velit. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; Sed aliquam, nisi quis porttitor congue, elit erat euismod orci, ac"}',101);
	tableMapEventData := []byte("m\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x03t10\x00\x02\xf5\xf6\x03\x04\n\x00\x03")

	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	tbls := [][]byte{
		[]byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfd\x80\x00\x00\x00\x01"),
		[]byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc)\x00\x00\x00\x00\x02\x00(\x00\x12\x00\x04\x00\x16\x00\x04\x00\f\x1a\x00\f!\x00key1key2\x06value1\x06value2\x80\x00\x00\x00\x01"),
	}

	for _, tbl := range tbls {
		rows.Rows = nil
		err = rows.Decode(tbl)
		require.NoError(t, err)
		require.Equal(t, "1", rows.Rows[0][1])
	}

	//nolint:misspell
	longTbls := [][]byte{
		[]byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc\xd0\n\x00\x00\x00\x01\x00\xcf\n\v\x00\x04\x00\f\x0f\x00text\xbe\x15Lorem ipsum dolor sit amet, consectetuer adipiscing elit. Aenean commodo ligula eget dolor. Aenean massa. Cum sociis natoque penatibus et magnis dis parturient montes, nascetur ridiculus mus. Donec quam felis, ultricies nec, pellentesque eu, pretium quis, sem. Nulla consequat massa quis enim. Donec pede justo, fringilla vel, aliquet nec, vulputate eget, arcu. In enim justo, rhoncus ut, imperdiet a, venenatis vitae, justo. Nullam dictum felis eu pede mollis pretium. Integer tincidunt. Cras dapibus. Vivamus elementum semper nisi. Aenean vulputate eleifend tellus. Aenean leo ligula, porttitor eu, consequat vitae, eleifend ac, enim. Aliquam lorem ante, dapibus in, viverra quis, feugiat a, tellus. Phasellus viverra nulla ut metus varius laoreet. Quisque rutrum. Aenean imperdiet. Etiam ultricies nisi vel augue. Curabitur ullamcorper ultricies nisi. Nam eget dui. Etiam rhoncus. Maecenas tempus, tellus eget condimentum rhoncus, sem quam semper libero, sit amet adipiscing sem neque sed ipsum. Nam quam nunc, blandit vel, luctus pulvinar, hendrerit id, lorem. Maecenas nec odio et ante tincidunt tempus. Donec vitae sapien ut libero venenatis faucibus. Nullam quis ante. Etiam sit amet orci eget eros faucibus tincidunt. Duis leo. Sed fringilla mauris sit amet nibh. Donec sodales sagittis magna. Sed consequat, leo eget bibendum sodales, augue velit cursus nunc, quis gravida magna mi a libero. Fusce vulputate eleifend sapien. Vestibulum purus quam, scelerisque ut, mollis sed, nonummy id, metus. Nullam accumsan lorem in dui. Cras ultricies mi eu turpis hendrerit fringilla. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; In ac dui quis mi consectetuer lacinia. Nam pretium turpis et arcu. Duis arcu tortor, suscipit eget, imperdiet nec, imperdiet iaculis, ipsum. Sed aliquam ultrices mauris. Integer ante arcu, accumsan a, consectetuer eget, posuere ut, mauris. Praesent adipiscing. Phasellus ullamcorper ipsum rutrum nunc. Nunc nonummy metus. Vestibulum volutpat pretium libero. Cras id dui. Aenean ut eros et nisl sagittis vestibulum. Nullam nulla eros, ultricies sit amet, nonummy id, imperdiet feugiat, pede. Sed lectus. Donec mollis hendrerit risus. Phasellus nec sem in justo pellentesque facilisis. Etiam imperdiet imperdiet orci. Nunc nec neque. Phasellus leo dolor, tempus non, auctor et, hendrerit quis, nisi. Curabitur ligula sapien, tincidunt non, euismod vitae, posuere imperdiet, leo. Maecenas malesuada. Praesent congue erat at massa. Sed cursus turpis vitae tortor. Donec posuere vulputate arcu. Phasellus accumsan cursus velit. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; Sed aliquam, nisi quis porttitor congue, elit erat euismod orci, ac\x80\x00\x00\x00e"),
	}

	for _, ltbl := range longTbls {
		rows.Rows = nil
		err = rows.Decode(ltbl)
		require.NoError(t, err)
		require.Equal(t, "101", rows.Rows[0][1])
	}
}

func TestParseJsonDecimal(t *testing.T) {
	// Table format:
	// mysql> desc t10;
	// +-------+---------------+------+-----+---------+-------+
	// | Field | Type          | Null | Key | Default | Extra |
	// +-------+---------------+------+-----+---------+-------+
	// | c1    | json          | YES  |     | NULL    |       |
	// | c2    | decimal(10,0) | YES  |     | NULL    |       |
	// +-------+---------------+------+-----+---------+-------+

	// CREATE TABLE `t10` (
	//   `c1` json DEFAULT NULL,
	//   `c2` decimal(10,0)
	// ) ENGINE=InnoDB DEFAULT CHARSET=utf8;

	//nolint:misspell
	// INSERT INTO `t10` (`c2`) VALUES (1);
	// INSERT INTO `t10` (`c1`, `c2`) VALUES ('{"key1": "value1", "key2": "value2"}', 1);
	// test json deserialization
	// INSERT INTO `t10`(`c1`,`c2`) VALUES ('{"text":"Lorem ipsum dolor sit amet, consectetuer adipiscing elit. Aenean commodo ligula eget dolor. Aenean massa. Cum sociis natoque penatibus et magnis dis parturient montes, nascetur ridiculus mus. Donec quam felis, ultricies nec, pellentesque eu, pretium quis, sem. Nulla consequat massa quis enim. Donec pede justo, fringilla vel, aliquet nec, vulputate eget, arcu. In enim justo, rhoncus ut, imperdiet a, venenatis vitae, justo. Nullam dictum felis eu pede mollis pretium. Integer tincidunt. Cras dapibus. Vivamus elementum semper nisi. Aenean vulputate eleifend tellus. Aenean leo ligula, porttitor eu, consequat vitae, eleifend ac, enim. Aliquam lorem ante, dapibus in, viverra quis, feugiat a, tellus. Phasellus viverra nulla ut metus varius laoreet. Quisque rutrum. Aenean imperdiet. Etiam ultricies nisi vel augue. Curabitur ullamcorper ultricies nisi. Nam eget dui. Etiam rhoncus. Maecenas tempus, tellus eget condimentum rhoncus, sem quam semper libero, sit amet adipiscing sem neque sed ipsum. Nam quam nunc, blandit vel, luctus pulvinar, hendrerit id, lorem. Maecenas nec odio et ante tincidunt tempus. Donec vitae sapien ut libero venenatis faucibus. Nullam quis ante. Etiam sit amet orci eget eros faucibus tincidunt. Duis leo. Sed fringilla mauris sit amet nibh. Donec sodales sagittis magna. Sed consequat, leo eget bibendum sodales, augue velit cursus nunc, quis gravida magna mi a libero. Fusce vulputate eleifend sapien. Vestibulum purus quam, scelerisque ut, mollis sed, nonummy id, metus. Nullam accumsan lorem in dui. Cras ultricies mi eu turpis hendrerit fringilla. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; In ac dui quis mi consectetuer lacinia. Nam pretium turpis et arcu. Duis arcu tortor, suscipit eget, imperdiet nec, imperdiet iaculis, ipsum. Sed aliquam ultrices mauris. Integer ante arcu, accumsan a, consectetuer eget, posuere ut, mauris. Praesent adipiscing. Phasellus ullamcorper ipsum rutrum nunc. Nunc nonummy metus. Vestibulum volutpat pretium libero. Cras id dui. Aenean ut eros et nisl sagittis vestibulum. Nullam nulla eros, ultricies sit amet, nonummy id, imperdiet feugiat, pede. Sed lectus. Donec mollis hendrerit risus. Phasellus nec sem in justo pellentesque facilisis. Etiam imperdiet imperdiet orci. Nunc nec neque. Phasellus leo dolor, tempus non, auctor et, hendrerit quis, nisi. Curabitur ligula sapien, tincidunt non, euismod vitae, posuere imperdiet, leo. Maecenas malesuada. Praesent congue erat at massa. Sed cursus turpis vitae tortor. Donec posuere vulputate arcu. Phasellus accumsan cursus velit. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; Sed aliquam, nisi quis porttitor congue, elit erat euismod orci, ac"}',101);
	tableMapEventData := []byte("m\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x03t10\x00\x02\xf5\xf6\x03\x04\n\x00\x03")

	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := RowsEvent{useDecimal: true}
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	tbls := [][]byte{
		[]byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfd\x80\x00\x00\x00\x01"),
		[]byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc)\x00\x00\x00\x00\x02\x00(\x00\x12\x00\x04\x00\x16\x00\x04\x00\f\x1a\x00\f!\x00key1key2\x06value1\x06value2\x80\x00\x00\x00\x01"),
	}

	for _, tbl := range tbls {
		rows.Rows = nil
		err = rows.Decode(tbl)
		require.NoError(t, err)
		require.True(t, rows.Rows[0][1].(decimal.Decimal).Equal(decimal.NewFromFloat(1)))
	}

	//nolint:misspell
	longTbls := [][]byte{
		[]byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc\xd0\n\x00\x00\x00\x01\x00\xcf\n\v\x00\x04\x00\f\x0f\x00text\xbe\x15Lorem ipsum dolor sit amet, consectetuer adipiscing elit. Aenean commodo ligula eget dolor. Aenean massa. Cum sociis natoque penatibus et magnis dis parturient montes, nascetur ridiculus mus. Donec quam felis, ultricies nec, pellentesque eu, pretium quis, sem. Nulla consequat massa quis enim. Donec pede justo, fringilla vel, aliquet nec, vulputate eget, arcu. In enim justo, rhoncus ut, imperdiet a, venenatis vitae, justo. Nullam dictum felis eu pede mollis pretium. Integer tincidunt. Cras dapibus. Vivamus elementum semper nisi. Aenean vulputate eleifend tellus. Aenean leo ligula, porttitor eu, consequat vitae, eleifend ac, enim. Aliquam lorem ante, dapibus in, viverra quis, feugiat a, tellus. Phasellus viverra nulla ut metus varius laoreet. Quisque rutrum. Aenean imperdiet. Etiam ultricies nisi vel augue. Curabitur ullamcorper ultricies nisi. Nam eget dui. Etiam rhoncus. Maecenas tempus, tellus eget condimentum rhoncus, sem quam semper libero, sit amet adipiscing sem neque sed ipsum. Nam quam nunc, blandit vel, luctus pulvinar, hendrerit id, lorem. Maecenas nec odio et ante tincidunt tempus. Donec vitae sapien ut libero venenatis faucibus. Nullam quis ante. Etiam sit amet orci eget eros faucibus tincidunt. Duis leo. Sed fringilla mauris sit amet nibh. Donec sodales sagittis magna. Sed consequat, leo eget bibendum sodales, augue velit cursus nunc, quis gravida magna mi a libero. Fusce vulputate eleifend sapien. Vestibulum purus quam, scelerisque ut, mollis sed, nonummy id, metus. Nullam accumsan lorem in dui. Cras ultricies mi eu turpis hendrerit fringilla. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; In ac dui quis mi consectetuer lacinia. Nam pretium turpis et arcu. Duis arcu tortor, suscipit eget, imperdiet nec, imperdiet iaculis, ipsum. Sed aliquam ultrices mauris. Integer ante arcu, accumsan a, consectetuer eget, posuere ut, mauris. Praesent adipiscing. Phasellus ullamcorper ipsum rutrum nunc. Nunc nonummy metus. Vestibulum volutpat pretium libero. Cras id dui. Aenean ut eros et nisl sagittis vestibulum. Nullam nulla eros, ultricies sit amet, nonummy id, imperdiet feugiat, pede. Sed lectus. Donec mollis hendrerit risus. Phasellus nec sem in justo pellentesque facilisis. Etiam imperdiet imperdiet orci. Nunc nec neque. Phasellus leo dolor, tempus non, auctor et, hendrerit quis, nisi. Curabitur ligula sapien, tincidunt non, euismod vitae, posuere imperdiet, leo. Maecenas malesuada. Praesent congue erat at massa. Sed cursus turpis vitae tortor. Donec posuere vulputate arcu. Phasellus accumsan cursus velit. Vestibulum ante ipsum primis in faucibus orci luctus et ultrices posuere cubilia Curae; Sed aliquam, nisi quis porttitor congue, elit erat euismod orci, ac\x80\x00\x00\x00e"),
	}

	for _, ltbl := range longTbls {
		rows.Rows = nil
		err = rows.Decode(ltbl)
		require.NoError(t, err)
		require.True(t, rows.Rows[0][1].(decimal.Decimal).Equal(decimal.NewFromFloat(101)))
	}
}

func TestEnum(t *testing.T) {
	// mysql> desc aenum;
	// +-------+-------------------------------------------+------+-----+---------+-------+
	// | Field | Type                                      | Null | Key | Default | Extra |
	// +-------+-------------------------------------------+------+-----+---------+-------+
	// | id    | int(11)                                   | YES  |     | NULL    |       |
	// | aset  | enum('0','1','2','3','4','5','6','7','8') | YES  |     | NULL    |       |
	// +-------+-------------------------------------------+------+-----+---------+-------+
	// 2 rows in set (0.00 sec)
	//
	// insert into aenum(id, aset) values(1, '0');
	tableMapEventData := []byte("\x42\x0f\x00\x00\x00\x00\x01\x00\x05\x74\x74\x65\x73\x74\x00\x05")
	tableMapEventData = append(tableMapEventData, []byte("\x61\x65\x6e\x75\x6d\x00\x02\x03\xfe\x02\xf7\x01\x03")...)
	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	data := []byte("\x42\x0f\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc\x01\x00\x00\x00\x01")

	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, int64(1), rows.Rows[0][1])
}

func TestMultiBytesEnum(t *testing.T) {
	// CREATE TABLE numbers (
	// 	id int auto_increment,
	// 	num ENUM( '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', '10', '11', '12', '13', '14', '15', '16', '17', '18', '19', '20', '21', '22', '23', '24', '25', '26', '27', '28', '29', '30', '31', '32', '33', '34', '35', '36', '37', '38', '39', '40', '41', '42', '43', '44', '45', '46', '47', '48', '49', '50', '51', '52', '53', '54', '55', '56', '57', '58', '59', '60', '61', '62', '63', '64', '65', '66', '67', '68', '69', '70', '71', '72', '73', '74', '75', '76', '77', '78', '79', '80', '81', '82', '83', '84', '85', '86', '87', '88', '89', '90', '91', '92', '93', '94', '95', '96', '97', '98', '99', '100', '101', '102', '103', '104', '105', '106', '107', '108', '109', '110', '111', '112', '113', '114', '115', '116', '117', '118', '119', '120', '121', '122', '123', '124', '125', '126', '127', '128', '129', '130', '131', '132', '133', '134', '135', '136', '137', '138', '139', '140', '141', '142', '143', '144', '145', '146', '147', '148', '149', '150', '151', '152', '153', '154', '155', '156', '157', '158', '159', '160', '161', '162', '163', '164', '165', '166', '167', '168', '169', '170', '171', '172', '173', '174', '175', '176', '177', '178', '179', '180', '181', '182', '183', '184', '185', '186', '187', '188', '189', '190', '191', '192', '193', '194', '195', '196', '197', '198', '199', '200', '201', '202', '203', '204', '205', '206', '207', '208', '209', '210', '211', '212', '213', '214', '215', '216', '217', '218', '219', '220', '221', '222', '223', '224', '225', '226', '227', '228', '229', '230', '231', '232', '233', '234', '235', '236', '237', '238', '239', '240', '241', '242', '243', '244', '245', '246', '247', '248', '249', '250', '251', '252', '253', '254', '255','256','257'

	// ),
	// primary key(id)
	// );

	//
	// insert into numbers(num) values ('0'), ('256');
	tableMapEventData := []byte("\x84\x0f\x00\x00\x00\x00\x01\x00\x05\x74\x74\x65\x73\x74\x00\x07")
	tableMapEventData = append(tableMapEventData, []byte("\x6e\x75\x6d\x62\x65\x72\x73\x00\x02\x03\xfe\x02\xf7\x02\x02")...)
	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	data := []byte("\x84\x0f\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc\x01\x00\x00\x00\x01\x00\xfc\x02\x00\x00\x00\x01\x01")

	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, int64(1), rows.Rows[0][1])
	require.Equal(t, int64(257), rows.Rows[1][1])
}

func TestSet(t *testing.T) {
	// mysql> desc aset;
	// +--------+---------------------------------------------------------------------------------------+------+-----+---------+-------+
	// | Field  | Type                                                                                  | Null | Key | Default | Extra |
	// +--------+---------------------------------------------------------------------------------------+------+-----+---------+-------+
	// | id     | int(11)                                                                               | YES  |     | NULL    |       |
	// | region | set('1','2','3','4','5','6','7','8','9','10','11','12','13','14','15','16','17','18') | YES  |     | NULL    |       |
	// +--------+---------------------------------------------------------------------------------------+------+-----+---------+-------+
	// 2 rows in set (0.00 sec)
	//
	// insert into aset(id, region) values(1, '1,3');

	tableMapEventData := []byte("\xe7\x0e\x00\x00\x00\x00\x01\x00\x05\x74\x74\x65\x73\x74\x00\x04")
	tableMapEventData = append(tableMapEventData, []byte("\x61\x73\x65\x74\x00\x02\x03\xfe\x02\xf8\x03\x03")...)
	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	data := []byte("\xe7\x0e\x00\x00\x00\x00\x01\x00\x02\x00\x02\xff\xfc\x01\x00\x00\x00\x05\x00\x00")

	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, int64(5), rows.Rows[0][1])
}

func TestJsonNull(t *testing.T) {
	// Table:
	// desc hj_order_preview
	// +------------------+------------+------+-----+-------------------+----------------+
	// | Field            | Type       | Null | Key | Default           | Extra          |
	// +------------------+------------+------+-----+-------------------+----------------+
	// | id               | int(13)    | NO   | PRI | <null>            | auto_increment |
	// | buyer_id         | bigint(13) | NO   |     | <null>            |                |
	// | order_sn         | bigint(13) | NO   |     | <null>            |                |
	// | order_detail     | json       | NO   |     | <null>            |                |
	// | is_del           | tinyint(1) | NO   |     | 0                 |                |
	// | add_time         | int(13)    | NO   |     | <null>            |                |
	// | last_update_time | timestamp  | NO   |     | CURRENT_TIMESTAMP |                |
	// +------------------+------------+------+-----+-------------------+----------------+
	// insert into hj_order_preview
	// (id, buyer_id, order_sn, is_del, add_time, last_update_time)
	// values (1, 95891865464386, 13376222192996417, 0, 1479983995, 1479983995)

	tableMapEventData := []byte("r\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x10hj_order_preview\x00\a\x03\b\b\xf5\x01\x03\x11\x02\x04\x00\x00")

	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	data := []byte("r\x00\x00\x00\x00\x00\x01\x00\x02\x00\a\xff\x80\x01\x00\x00\x00B\ue4d06W\x00\x00A\x10@l\x9a\x85/\x00\x00\x00\x00\x00\x00{\xc36X\x00\x00\x00\x00")

	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Len(t, rows.Rows[0][3], 0)
}

func TestJsonCompatibility(t *testing.T) {
	// Table:
	// mysql> desc t11;
	// +----------+--------------+------+-----+---------+-------------------+
	// | Field    | Type         | Null | Key | Default | Extra             |
	// +----------+--------------+------+-----+---------+-------------------+
	// | id       | int(11)      | YES  |     | NULL    |                   |
	// | cfg      | varchar(100) | YES  |     | NULL    |                   |
	// | cfg_json | json         | YES  |     | NULL    | VIRTUAL GENERATED |
	// | age      | int(11)      | YES  |     | NULL    |                   |
	// +----------+--------------+------+-----+---------+-------------------+
	// mysql> insert into t11(id, cfg) values (1, '{}');

	// test json deserialization
	// mysql> update t11 set cfg = '{"a":1234}' where id = 1;
	// mysql> update test set cfg = '{}' where id = 1;

	tableMapEventData := []byte("l\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x03t11\x00\x04\x03\x0f\xf5\x03\x03d\x00\x04\x0f")

	tableMapEvent := new(TableMapEvent)
	tableMapEvent.tableIDSize = 6
	err := tableMapEvent.Decode(tableMapEventData)
	require.NoError(t, err)

	rows := new(RowsEvent)
	rows.tableIDSize = 6
	rows.tables = make(map[uint64]*TableMapEvent)
	rows.tables[tableMapEvent.TableID] = tableMapEvent
	rows.Version = 2

	data := []byte("l\x00\x00\x00\x00\x00\x01\x00\x02\x00\x04\xff\xf8\x01\x00\x00\x00\x02{}\x05\x00\x00\x00\x00\x00\x00\x04\x00")
	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, "{}", rows.Rows[0][2])

	// after MySQL 5.7.22
	data = []byte("l\x00\x00\x00\x00\x00\x01\x00\x02\x00\x04\xff\xff\xf8\x01\x00\x00\x00\x02{}\x05\x00\x00\x00\x00\x00\x00\x04\x00\xf8\x01\x00\x00\x00\n{\"a\":1234}\r\x00\x00\x00\x00\x01\x00\x0c\x00\x0b\x00\x01\x00\x05\xd2\x04a")
	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, "{}", rows.Rows[1][2])
	require.Equal(t, "{\"a\":1234}", rows.Rows[2][2])

	data = []byte("l\x00\x00\x00\x00\x00\x01\x00\x02\x00\x04\xff\xff\xf8\x01\x00\x00\x00\n{\"a\":1234}\r\x00\x00\x00\x00\x01\x00\x0c\x00\x0b\x00\x01\x00\x05\xd2\x04a\xf8\x01\x00\x00\x00\x02{}\x05\x00\x00\x00\x00\x00\x00\x04\x00")
	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, "{\"a\":1234}", rows.Rows[1][2])
	require.Equal(t, "{}", rows.Rows[2][2])

	// before MySQL 5.7.22
	rows.ignoreJSONDecodeErr = true
	data = []byte("l\x00\x00\x00\x00\x00\x01\x00\x02\x00\x04\xff\xff\xf8\x01\x00\x00\x00\x02{}\x05\x00\x00\x00\x00\x01\x00\x0c\x00\xf8\x01\x00\x00\x00\n{\"a\":1234}\r\x00\x00\x00\x00\x01\x00\x0c\x00\x0b\x00\x01\x00\x05\xd2\x04a")
	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	require.Equal(t, "null", rows.Rows[1][2])
	require.Equal(t, "{\"a\":1234}", rows.Rows[2][2])

	rows.ignoreJSONDecodeErr = false
	data = []byte("l\x00\x00\x00\x00\x00\x01\x00\x02\x00\x04\xff\xff\xf8\x01\x00\x00\x00\n{\"a\":1234}\r\x00\x00\x00\x00\x00\x00\x04\x00\x00\x00\x01\x00\x05\xd2\x04a\xf8\x01\x00\x00\x00\x02{}\x05\x00\x00\x00\x00\x00\x00\x04\x00")
	rows.Rows = nil
	err = rows.Decode(data)
	require.NoError(t, err)
	// this value is wrong in binlog, but can be parsed without error
	require.Equal(t, "{}", rows.Rows[1][2])
	require.Equal(t, "{}", rows.Rows[2][2])
}

func TestDecodeDatetime2(t *testing.T) {
	testcases := []struct {
		data        []byte
		dec         uint16
		getFracTime bool
		expected    string
	}{
		{[]byte("\xfe\xf3\xff\x7e\xfb"), 0, true, "9999-12-31 23:59:59"},
		{[]byte("\x99\x9a\xb8\xf7\xaa"), 0, true, "2016-10-28 15:30:42"},
		{[]byte("\x99\x98\x38\xf7\xaa"), 0, false, "2016-00-28 15:30:42"},
		{[]byte("\x99\x9a\x80\xf7\xaa"), 0, false, "2016-10-00 15:30:42"},
		// days that do not exist, stored with ALLOW_INVALID_DATES
		{[]byte("\x99\xa5\xbc\xc8\xb8"), 0, false, "2020-02-30 12:34:56"},
		{[]byte("\x99\xa5\xbc\xc8\xb8\x01\xe2\x40"), uint16(6), false, "2020-02-30 12:34:56.123456"},
		{[]byte("\x99\xa9\x7e\x00\x00"), 0, false, "2021-04-31 00:00:00"},
		{[]byte("\x99\xa2\x7a\x00\x00"), 0, false, "2019-02-29 00:00:00"},
		{[]byte("\x9a\xa9\xba\x00\x00"), 0, false, "2100-02-29 00:00:00"},
		{[]byte("\x99\xa5\xba\xc8\xb8"), 0, true, "2020-02-29 12:34:56"},
		{[]byte("\x99\x02\xc2\x00\x00"), 0, true, "1970-01-01 00:00:00"},
		{[]byte("\x80\x00\x00\x00\x00"), 0, false, "0000-00-00 00:00:00"},
		{[]byte("\x80\x00\x02\xf1\x05"), 0, false, "0000-00-01 15:04:05"},
		{[]byte("\x80\x03\x82\x00\x00"), 0, false, "0001-01-01 00:00:00"},
		{[]byte("\x80\x03\x82\x00\x00\x0c"), uint16(2), false, "0001-01-01 00:00:00.12"},
		{[]byte("\x80\x03\x82\x00\x00\x04\xd3"), uint16(4), false, "0001-01-01 00:00:00.1235"},
		{[]byte("\x80\x03\x82\x00\x00\x01\xe2\x40"), uint16(6), false, "0001-01-01 00:00:00.123456"},
	}
	for _, tc := range testcases {
		for _, parseTime := range []bool{true, false} {
			value, _, err := decodeDatetime2(tc.data, tc.dec, parseTime)
			require.NoError(t, err)
			switch v := value.(type) {
			case fracTime:
				require.True(t, parseTime)
				require.True(t, tc.getFracTime, "got fracTime %s for %s", v, tc.expected)
				require.Equal(t, tc.expected, v.String())
			case string:
				require.False(t, parseTime && tc.getFracTime)
				require.Equal(t, tc.expected, v)
			default:
				require.FailNow(t, "invalid value type: %T", value)
			}
		}
	}
}

func TestDecodeDatetime(t *testing.T) {
	// MYSQL_TYPE_DATETIME, the format of DATETIME columns created before
	// MySQL 5.6.4, stores YYYYMMDDhhmmss as a little-endian uint64.
	testcases := []struct {
		value    uint64
		isTime   bool
		expected string
	}{
		{20161028153042, true, "2016-10-28 15:30:42"},
		{20200229123456, true, "2020-02-29 12:34:56"},
		{20160028153042, false, "2016-00-28 15:30:42"},
		{20161000153042, false, "2016-10-00 15:30:42"},
		{20200230123456, false, "2020-02-30 12:34:56"},
		{20210431000000, false, "2021-04-31 00:00:00"},
		{20190229000000, false, "2019-02-29 00:00:00"},
		{229000000, false, "0000-02-29 00:00:00"},
	}
	for _, tc := range testcases {
		data := binary.LittleEndian.AppendUint64(nil, tc.value)
		for _, parseTime := range []bool{true, false} {
			e := &RowsEvent{parseTime: parseTime}
			value, n, err := e.decodeValue(data, mysql.MYSQL_TYPE_DATETIME, 0, false, false)
			require.NoError(t, err)
			require.Equal(t, 8, n)
			switch v := value.(type) {
			case time.Time:
				require.True(t, parseTime)
				require.True(t, tc.isTime, "got time.Time %v for %s", v, tc.expected)
				require.Equal(t, tc.expected, v.Format(time.DateTime))
			case string:
				require.False(t, parseTime && tc.isTime)
				require.Equal(t, tc.expected, v)
			default:
				require.FailNowf(t, "invalid value type", "%T", value)
			}
		}
	}
}

func TestTableMapNullable(t *testing.T) {
	/*
		create table _null (c1 int null, c2 int not null default '2', c3 timestamp default now(), c4 text);
	*/
	nullables := []bool{true, false, false, true}
	testcases := [][]byte{
		// mysql 5.7
		[]byte("z\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_null\x00\x04\x03\x03\x11\xfc\x02\x00\x02\t"),
		// mysql 8.0
		[]byte("z\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_null\x00\x04\x03\x03\x11\xfc\x02\x00\x02\t\x01\x01\x00\x02\x01\xe0\x04\f\x02c1\x02c2\x02c3\x02c4"),
		// mariadb 10.4
		[]byte("\x1e\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_null\x00\x04\x03\x03\x11\xfc\x02\x00\x02\t"),
		// mariadb 10.5
		[]byte("\x1d\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_null\x00\x04\x03\x03\x11\xfc\x02\x00\x02\t\x01\x01\x00\x02\x01\xe0\x04\f\x02c1\x02c2\x02c3\x02c4"),
	}

	for _, tc := range testcases {
		tableMapEvent := new(TableMapEvent)
		tableMapEvent.tableIDSize = 6
		err := tableMapEvent.Decode(tc)
		require.NoError(t, err)
		require.Equal(t, int(tableMapEvent.ColumnCount), len(nullables))
		for i := 0; i < int(tableMapEvent.ColumnCount); i++ {
			available, nullable := tableMapEvent.Nullable(i)
			require.True(t, available)
			require.Equal(t, nullables[i], nullable)
		}
	}
}

func TestTableMapOptMetaNames(t *testing.T) {
	/*
		CREATE TABLE `_types` (
			`b_bit` bit(64) NOT NULL DEFAULT b'0',

			`n_boolean` boolean not null default '0',
			`n_tinyint` tinyint not null default '0',
			`n_smallint` smallint not null default '0',
			`n_mediumint` mediumint not null default '0',
			`n_int` int not null default '0',
			`n_bigint` bigint not null default '0',
			`n_decimal` decimal(65,30) not null default '0',
			`n_float` float not null default '0',
			`n_double` double not null default '0',

			`nu_tinyint` tinyint unsigned not null default '0',
			`nu_smallint` smallint unsigned not null default '0',
			`nu_mediumint` mediumint unsigned not null default '0',
			`nu_int` int unsigned not null default '0',
			`nu_bigint` bigint unsigned not null default '0',
			`nu_decimal` decimal(65,30) unsigned not null default '0',
			`nu_float` float unsigned not null default '0',
			`nu_double` double unsigned not null default '0',

			`t_year` year default null,
			`t_date` date default null,
			`t_time` time default null,
			`t_ftime` time(6) default null,
			`t_datetime` datetime default null,
			`t_fdatetime` datetime(6) default null,
			`t_timestamp` timestamp default current_timestamp,
			`t_ftimestamp` timestamp(6) default current_timestamp(6),

			`c_char` char(255) not null default '',
			`c_varchar` varchar(255) not null default '',
			`c_binary` binary(64) not null default '',
			`c_varbinary` varbinary(64) not null default '',
			`c_tinyblob` tinyblob,
			`c_blob` blob,
			`c_mediumblob` mediumblob,
			`c_longblob` longblob,
			`c_tinytext` tinytext,
			`c_text` text,
			`c_mediumtext` mediumtext,
			`c_longtext` longtext,

			`e_enum` enum('a','b') default 'a',
			`s_set` set('1','2') default '1',
			`g_geometry` geometry DEFAULT NULL,
			`j_json` json DEFAULT NULL
		);
		insert into _types values ();
	*/
	colNames := []string{
		"b_bit",
		"n_boolean",
		"n_tinyint",
		"n_smallint",
		"n_mediumint",
		"n_int",
		"n_bigint",
		"n_decimal",
		"n_float",
		"n_double",
		"nu_tinyint",
		"nu_smallint",
		"nu_mediumint",
		"nu_int",
		"nu_bigint",
		"nu_decimal",
		"nu_float",
		"nu_double",
		"t_year",
		"t_date",
		"t_time",
		"t_ftime",
		"t_datetime",
		"t_fdatetime",
		"t_timestamp",
		"t_ftimestamp",
		"c_char",
		"c_varchar",
		"c_binary",
		"c_varbinary",
		"c_tinyblob",
		"c_blob",
		"c_mediumblob",
		"c_longblob",
		"c_tinytext",
		"c_text",
		"c_mediumtext",
		"c_longtext",
		"e_enum",
		"s_set",
		"g_geometry",
		"j_json",
	}
	enumVals := [][]string{{"a", "b"}}
	setVals := [][]string{{"1", "2"}}

	testcases := []struct {
		data     []byte
		hasNames bool
	}{
		// mysql 5.7
		{data: []byte("u\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x00*\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xf5&\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xce\xfc\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\x00\x00\xfc\xc0\xff\x03")},
		// mysql 8.0
		{data: []byte("j\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x00*\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xf5&\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xce\xfc\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\x00\x00\xfc\xc3\xff\x03\x01\x03\x00\u007f\x80\x03\f\xe0\xe0??????\xe0\xe0\xe0\xe0\a\x01\x00\x04\xfc\x94\x01\x05b_bit\tn_boolean\tn_tinyint\nn_smallint\vn_mediumint\x05n_int\bn_bigint\tn_decimal\an_float\bn_double\nnu_tinyint\vnu_smallint\fnu_mediumint\x06nu_int\tnu_bigint\nnu_decimal\bnu_float\tnu_double\x06t_year\x06t_date\x06t_time\at_ftime\nt_datetime\vt_fdatetime\vt_timestamp\ft_ftimestamp\x06c_char\tc_varchar\bc_binary\vc_varbinary\nc_tinyblob\x06c_blob\fc_mediumblob\nc_longblob\nc_tinytext\x06c_text\fc_mediumtext\nc_longtext\x06e_enum\x05s_set\ng_geometry\x06j_json\n\x01\xe0\x05\x05\x02\x011\x012\x06\x05\x02\x01a\x01b"), hasNames: true},
		// mariadb 10.4
		{data: []byte("\x1b\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x00*\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xfc&\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xce\xfc\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\x00\x00\xfc\xc0\xff\x03")},
		// mariadb 10.5
		{data: []byte("\x1a\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x00*\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xfc&\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xce\xfc\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\x00\x00\xfc\xc0\xff\x03\x01\x03\x00\u007f\xc0\x03\x0e\xe0\xe0??????\xe0\xe0\xe0\xe0?.\a\x01\x00\x04\xfc\x94\x01\x05b_bit\tn_boolean\tn_tinyint\nn_smallint\vn_mediumint\x05n_int\bn_bigint\tn_decimal\an_float\bn_double\nnu_tinyint\vnu_smallint\fnu_mediumint\x06nu_int\tnu_bigint\nnu_decimal\bnu_float\tnu_double\x06t_year\x06t_date\x06t_time\at_ftime\nt_datetime\vt_fdatetime\vt_timestamp\ft_ftimestamp\x06c_char\tc_varchar\bc_binary\vc_varbinary\nc_tinyblob\x06c_blob\fc_mediumblob\nc_longblob\nc_tinytext\x06c_text\fc_mediumtext\nc_longtext\x06e_enum\x05s_set\ng_geometry\x06j_json\n\x01\xe0\x05\x05\x02\x011\x012\x06\x05\x02\x01a\x01b"), hasNames: true},
	}

	for _, tc := range testcases {
		tableMapEvent := new(TableMapEvent)
		tableMapEvent.tableIDSize = 6
		err := tableMapEvent.Decode(tc.data)
		require.NoError(t, err)

		if tc.hasNames {
			require.Equal(t, colNames, tableMapEvent.ColumnNameString())
			require.Equal(t, setVals, tableMapEvent.SetStrValueString())
			require.Equal(t, enumVals, tableMapEvent.EnumStrValueString())
		} else {
			require.Equal(t, []string(nil), tableMapEvent.ColumnNameString())
			require.Equal(t, [][]string(nil), tableMapEvent.SetStrValueString())
			require.Equal(t, [][]string(nil), tableMapEvent.EnumStrValueString())
		}
	}
}

// tableMapEventPrim2 is the MySQL 8.0 event for _prim2 in
// TestTableMapOptMetaPrimaryKey, also used by the truncation, corruption and
// fuzz tests.
var tableMapEventPrim2 = []byte("m\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_prim2\x00\x04\x03\xfe\x03\x0f\x04\xfe(P\x00\x05\x01\x01\x00\x02\x01\xe0\x04\x12\x04col1\x03id1\x04col2\x03id2\t\x04\x01\x00\x03\n")

func TestTableMapOptMetaPrimaryKey(t *testing.T) {
	/*
		create table _prim (id2 int, col varchar(30), id1 bigint, primary key (id1, id2));
	*/
	case1PrimaryKey := []uint64{2, 0}
	case1PrimaryKeyPrefix := []uint64{0, 0}

	/*
		create table _prim2 (col1 int, id1 char(10), col2 int, id2 varchar(20), primary key (id1, id2(10)));
	*/
	case2PrimaryKey := []uint64{1, 3}
	case2PrimaryKeyPrefix := []uint64{0, 10}

	testcases := []struct {
		data                     []byte
		expectedPrimaryKey       []uint64
		expectedPrimaryKeyPrefix []uint64
	}{
		{
			// mysql 5.7, case1
			data:                     []byte("w\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_prim\x00\x03\x03\x0f\b\x02x\x00\x02"),
			expectedPrimaryKey:       []uint64(nil),
			expectedPrimaryKeyPrefix: []uint64(nil),
		},
		{
			// mysql 8.0, case1
			data:                     []byte("l\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_prim\x00\x03\x03\x0f\b\x02x\x00\x02\x01\x01\x00\x02\x01\xe0\x04\f\x03id2\x03col\x03id1\b\x02\x02\x00"),
			expectedPrimaryKey:       case1PrimaryKey,
			expectedPrimaryKeyPrefix: case1PrimaryKeyPrefix,
		},
		{
			// mariadb 10.4, case1
			data:                     []byte("\x1c\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_prim\x00\x03\x03\x0f\b\x02x\x00\x02"),
			expectedPrimaryKey:       []uint64(nil),
			expectedPrimaryKeyPrefix: []uint64(nil),
		},
		{
			// mariadb 10.5, case1
			data:                     []byte("\x1b\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x05_prim\x00\x03\x03\x0f\b\x02x\x00\x02\x01\x01\x00\x02\x01\xe0\x04\f\x03id2\x03col\x03id1\b\x02\x02\x00"),
			expectedPrimaryKey:       case1PrimaryKey,
			expectedPrimaryKeyPrefix: case1PrimaryKeyPrefix,
		},
		{
			// mysql 5.7, case2
			data:                     []byte("y\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_prim2\x00\x04\x03\xfe\x03\x0f\x04\xfe(P\x00\x05"),
			expectedPrimaryKey:       []uint64(nil),
			expectedPrimaryKeyPrefix: []uint64(nil),
		},
		{
			// mysql 8.0, case2
			data:                     tableMapEventPrim2,
			expectedPrimaryKey:       case2PrimaryKey,
			expectedPrimaryKeyPrefix: case2PrimaryKeyPrefix,
		},
		{
			// mariadb 10.4, case2
			data:                     []byte("\x1d\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_prim2\x00\x04\x03\xfe\x03\x0f\x04\xfe(P\x00\x05"),
			expectedPrimaryKey:       []uint64(nil),
			expectedPrimaryKeyPrefix: []uint64(nil),
		},
		{
			// mariadb 10.5, case2
			data:                     []byte("\x1c\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_prim2\x00\x04\x03\xfe\x03\x0f\x04\xfe(P\x00\x05\x01\x01\x00\x02\x01\xe0\x04\x12\x04col1\x03id1\x04col2\x03id2\t\x04\x01\x00\x03\n"),
			expectedPrimaryKey:       case2PrimaryKey,
			expectedPrimaryKeyPrefix: case2PrimaryKeyPrefix,
		},
	}

	for _, tc := range testcases {
		tableMapEvent := new(TableMapEvent)
		tableMapEvent.tableIDSize = 6
		err := tableMapEvent.Decode(tc.data)
		require.NoError(t, err)
		require.Equal(t, tc.expectedPrimaryKey, tableMapEvent.PrimaryKey)
		require.Equal(t, tc.expectedPrimaryKeyPrefix, tableMapEvent.PrimaryKeyPrefix)
	}
}

func TestTableMapOptMetaVisibility(t *testing.T) {
	/*
		SET GLOBAL binlog_row_image = FULL;
		SET GLOBAL binlog_row_metadata = FULL;	-- if applicable

		CREATE DATABASE test;
		USE test;
	*/

	/*
		CREATE TABLE _visibility(
		    `col0` INT INVISIBLE,
		    `col1` INT,
		    `col2` INT INVISIBLE,
		    `col3` INT,
		    `col4` INT,
		    `col5` INT INVISIBLE,
		    `col6` INT INVISIBLE,
		    `col7` INT INVISIBLE,
		    `col8` INT,
		    `col9` INT INVISIBLE,
		    `col10` INT INVISIBLE
		);
	*/
	case1VisibilityBitmap := []byte{0x58, 0x80}
	case1VisibilityMap := map[int]bool{
		0:  false,
		1:  true,
		2:  false,
		3:  true,
		4:  true,
		5:  false,
		6:  false,
		7:  false,
		8:  true,
		9:  false,
		10: false,
	}

	/*
		CREATE TABLE _visibility(
		    `col0` INT,
		    `col1` INT,
		    `col2` INT,
		    `col3` INT,
		    `col4` INT,
		    `col5` INT,
		    `col6` INT,
		    `col7` INT,
		    `col8` INT,
		    `col9` INT,
		    `col10` INT
		);
	*/
	case2VisibilityBitmap := []byte{0xff, 0xe0}
	case2VisibilityMap := map[int]bool{
		0:  true,
		1:  true,
		2:  true,
		3:  true,
		4:  true,
		5:  true,
		6:  true,
		7:  true,
		8:  true,
		9:  true,
		10: true,
	}

	// Invisible column and INVISIBLE keyword is available only on MySQL 8.0.23+
	testcases := []struct {
		data                     []byte
		expectedVisibilityBitmap []byte
		expectedVisibilityMap    map[int]bool
	}{
		{
			// mysql 8.0, case1
			data:                     []byte("^\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x0b_visibility\x00\x0b\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x00\xff\x07\x01\x02\x00\x00\x048\x04col0\x04col1\x04col2\x04col3\x04col4\x04col5\x04col6\x04col7\x04col8\x04col9\x05col10\x0c\x02X\x80"),
			expectedVisibilityBitmap: case1VisibilityBitmap,
			expectedVisibilityMap:    case1VisibilityMap,
		},
		{
			// mysql 5.7, case2
			data:                     []byte("m\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x0b_visibility\x00\x0b\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x00\xff\x07"),
			expectedVisibilityBitmap: []byte(nil),
			expectedVisibilityMap:    map[int]bool(nil),
		},
		{
			// mysql 8.0, case2
			data:                     []byte("^\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x0b_visibility\x00\x0b\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x00\xff\x07\x01\x02\x00\x00\x048\x04col0\x04col1\x04col2\x04col3\x04col4\x04col5\x04col6\x04col7\x04col8\x04col9\x05col10\x0c\x02\xff\xe0"),
			expectedVisibilityBitmap: case2VisibilityBitmap,
			expectedVisibilityMap:    case2VisibilityMap,
		},
		{
			// mariadb 10.4, case2
			data:                     []byte("\x12\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x0b_visibility\x00\x0b\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x00\xff\x07"),
			expectedVisibilityBitmap: []byte(nil),
			expectedVisibilityMap:    map[int]bool(nil),
		},
		{
			// mariadb 10.5, case2
			data:                     []byte("\x12\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x0b_visibility\x00\x0b\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x03\x00\xff\x07\x01\x02\x00\x00\x048\x04col0\x04col1\x04col2\x04col3\x04col4\x04col5\x04col6\x04col7\x04col8\x04col9\x05col10"),
			expectedVisibilityBitmap: []byte(nil),
			expectedVisibilityMap:    map[int]bool(nil),
		},
	}

	for _, tc := range testcases {
		tableMapEvent := new(TableMapEvent)
		tableMapEvent.tableIDSize = 6
		err := tableMapEvent.Decode(tc.data)
		require.NoError(t, err)
		require.Equal(t, tc.expectedVisibilityBitmap, tableMapEvent.VisibilityBitmap)
		require.Equal(t, tc.expectedVisibilityMap, tableMapEvent.VisibilityMap())
	}
}

func TestRowsDataExtraData(t *testing.T) {
	// Only after mysql 8.0.16 version can be parsed from extradata to 'partition info' and 'ndb info'
	testcases := []struct {
		data                    []byte
		tableData               []byte
		eventType               EventType
		expectPartitionID       uint16
		expectSourcePartitionID uint16
		expectNdbFormat         byte
		expectNdbData           []byte
	}{
		/*
			mysql-cluster 8.0.32

			+-------+------+------+-----+---------+-------+
			| Field | Type | Null | Key | Default | Extra |
			+-------+------+------+-----+---------+-------+
			| p     | int  | NO   | PRI | NULL    |       |
			| c     | int  | YES  | UNI | NULL    |       |
			+-------+------+------+-----+---------+-------+

			CREATE TABLE t (
				p INT PRIMARY KEY,
				c INT,
				UNIQUE KEY u (c)
			)   ENGINE NDB;

			INSERT INTO t VALUES (1,1), (2,2), (3,3), (4,4), (5,5);
		*/
		{
			data:                    []byte("s\x00\x00\x00\x00\x00\x01\x00\x0f\x00\x00\f\x00\x01\x00\x00\x04\x80\x00\x04\x00\x00\x00\x02\xff\x00\x01\x00\x00\x00\x01\x00\x00\x00\x00\x02\x00\x00\x00\x02\x00\x00\x00\x00\x04\x00\x00\x00\x04\x00\x00\x00\x00\x03\x00\x00\x00\x03\x00\x00\x00\x00\x05\x00\x00\x00\x05\x00\x00\x00"),
			tableData:               []byte("s\x00\x00\x00\x00\x00\x01\x00\abdteste\x00\x01t\x00\x02\x03\x03\x00\x02\x01\x01\x00"),
			eventType:               WRITE_ROWS_EVENTv2,
			expectPartitionID:       0x0,
			expectSourcePartitionID: 0x0,
			expectNdbFormat:         0x0,
			expectNdbData:           []byte("\x01\x00\x00\x04\x80\x00\x04\x00\x00\x00"),
		},
		/*
				mysql 8.0.16

				+-------+------+------+-----+---------+-------+
				| Field | Type | Null | Key | Default | Extra |
				+-------+------+------+-----+---------+-------+
				| id    | int  | YES  |     | NULL    |       |
				+-------+------+------+-----+---------+-------+

				CREATE TABLE test (id INTEGER)
			            PARTITION BY RANGE (id) (
			                PARTITION p0 VALUES LESS THAN (1),
			                PARTITION p1 VALUES LESS THAN (2),
			                PARTITION p2 VALUES LESS THAN (3),
			                PARTITION p3 VALUES LESS THAN (4),
			                PARTITION p4 VALUES LESS THAN (5)
			            );

				INSERT INTO test (id) VALUES(3);
				UPDATE test set id = 1 WHERE id = 3;
		*/
		{
			data:                    []byte("p\x03\x00\x00\x00\x00\x01\x00\x05\x00\x01\x03\x00\x01\xff\x00\x03\x00\x00\x00"),
			tableData:               []byte("p\x03\x00\x00\x00\x00\x01\x00\x04test\x00\x04test\x00\x01\x03\x00\x01\x01\x01\x00"),
			eventType:               WRITE_ROWS_EVENTv2,
			expectPartitionID:       0x3,
			expectSourcePartitionID: 0x0,
			expectNdbFormat:         0x0,
			expectNdbData:           []byte(nil),
		},
		{
			data:                    []byte("p\x03\x00\x00\x00\x00\x01\x00\a\x00\x01\x01\x00\x03\x00\x01\xff\xff\x00\x03\x00\x00\x00\x00\x01\x00\x00\x00"),
			tableData:               []byte("p\x03\x00\x00\x00\x00\x01\x00\x04test\x00\x04test\x00\x01\x03\x00\x01\x01\x01\x00"),
			eventType:               UPDATE_ROWS_EVENTv2,
			expectPartitionID:       0x1,
			expectSourcePartitionID: 0x3,
			expectNdbFormat:         0x0,
			expectNdbData:           []byte(nil),
		},
		// mysql 5.7 and mariadb 14(15) does not surpot extra data
		{
			data:                    []byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x01\xff\xfe\x03\x00\x00\x00"),
			tableData:               []byte("m\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x04test\x00\x01\x03\x00\x01"),
			eventType:               WRITE_ROWS_EVENTv2,
			expectPartitionID:       0x0,
			expectSourcePartitionID: 0x0,
			expectNdbFormat:         0x0,
			expectNdbData:           []byte(nil),
		},
		{
			data:                    []byte("m\x00\x00\x00\x00\x00\x01\x00\x02\x00\x01\xff\xff\xfe\x03\x00\x00\x00\xfe\x01\x00\x00\x00"),
			tableData:               []byte("m\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x04test\x00\x01\x03\x00\x01"),
			eventType:               UPDATE_ROWS_EVENTv2,
			expectPartitionID:       0x0,
			expectSourcePartitionID: 0x0,
			expectNdbFormat:         0x0,
			expectNdbData:           []byte(nil),
		},
	}

	for _, tc := range testcases {
		tableMapEvent := new(TableMapEvent)
		tableMapEvent.tableIDSize = 6
		err := tableMapEvent.Decode(tc.tableData)
		require.NoError(t, err)

		rowsEvent := new(RowsEvent)
		rowsEvent.tableIDSize = 6
		rowsEvent.tables = make(map[uint64]*TableMapEvent)
		rowsEvent.tables[tableMapEvent.TableID] = tableMapEvent
		rowsEvent.Version = 2
		rowsEvent.eventType = tc.eventType

		err = rowsEvent.Decode(tc.data)
		require.NoError(t, err)
		require.Equal(t, tc.expectPartitionID, rowsEvent.PartitionId)
		require.Equal(t, tc.expectSourcePartitionID, rowsEvent.SourcePartitionId)
		require.Equal(t, tc.expectNdbFormat, rowsEvent.NdbFormat)
		require.Equal(t, tc.expectNdbData, rowsEvent.NdbData)
	}
}

// TestRowsEventDecodeHeaderTruncated cuts rows events inside their header.
// Every cut must give an error that wraps io.ErrUnexpectedEOF, not a panic.
func TestRowsEventDecodeHeaderTruncated(t *testing.T) {
	testcases := []struct {
		name      string
		data      []byte
		version   int
		eventType EventType
		headerLen int
	}{
		{
			// From TestRowsDataExtraData: NDB extra row info, 2 columns.
			name:      "v2 with NDB info",
			data:      []byte("s\x00\x00\x00\x00\x00\x01\x00\x0f\x00\x00\f\x00\x01\x00\x00\x04\x80\x00\x04\x00\x00\x00\x02\xff\x00\x01\x00\x00\x00"),
			version:   2,
			eventType: WRITE_ROWS_EVENTv2,
			headerLen: 25,
		},
		{
			// From TestRowsDataExtraData: partition ids, two column bitmaps.
			name:      "v2 update with partition ids",
			data:      []byte("p\x03\x00\x00\x00\x00\x01\x00\a\x00\x01\x01\x00\x03\x00\x01\xff\xff\x00\x03\x00\x00\x00\x00\x01\x00\x00\x00"),
			version:   2,
			eventType: UPDATE_ROWS_EVENTv2,
			headerLen: 18,
		},
		{
			name:      "v1 update",
			data:      []byte("@\x01\x00\x00\x00\x00\x01\x00\x02\xff\xfc\x01\x00\x00\x00"),
			version:   1,
			eventType: UPDATE_ROWS_EVENTv1,
			headerLen: 11,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			newEvent := func() *RowsEvent {
				return &RowsEvent{
					Version:     tc.version,
					tableIDSize: 6,
					eventType:   tc.eventType,
					needBitmap2: tc.eventType == UPDATE_ROWS_EVENTv1 || tc.eventType == UPDATE_ROWS_EVENTv2,
				}
			}
			// With no table map, a complete header still fails, but only at
			// the table lookup.
			headerLen, err := newEvent().DecodeHeader(tc.data)
			require.ErrorIs(t, err, errMissingTableMapEvent)
			require.Zero(t, headerLen)

			table := &TableMapEvent{tableIDSize: 6, ColumnCount: 2, ColumnType: []byte{3, 3}, ColumnMeta: []uint16{0, 0}}
			e := newEvent()
			e.tables = map[uint64]*TableMapEvent{mysql.FixedLengthInt(tc.data[:6]): table}
			headerLen, err = e.DecodeHeader(tc.data)
			require.NoError(t, err)
			require.Equal(t, tc.headerLen, headerLen)

			// The header alone, as in an event with no rows, still decodes.
			headerLen, err = e.DecodeHeader(tc.data[:tc.headerLen])
			require.NoError(t, err)
			require.Equal(t, tc.headerLen, headerLen)

			for n := range headerLen {
				_, err := newEvent().DecodeHeader(tc.data[:n])
				require.ErrorIs(t, err, io.ErrUnexpectedEOF, "cut at %d of %d", n, headerLen)
			}
		})
	}
}

// TestRowsEventDecodeHeaderInvalid checks rows event headers whose lengths do
// not fit the event. None of them may panic.
func TestRowsEventDecodeHeaderInvalid(t *testing.T) {
	// v2 returns a version 2 header for table id 1 with the given extra data
	// (type code and info) and the bytes after it.
	v2 := func(extra []byte, rest ...byte) []byte {
		data := []byte{1, 0, 0, 0, 0, 0, 1, 0}
		data = binary.LittleEndian.AppendUint16(data, uint16(len(extra)+2))
		data = append(data, extra...)
		return append(data, rest...)
	}
	maxColumnCount := []byte{0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}

	testcases := []struct {
		name      string
		data      []byte
		eventType EventType
		err       string // the error message has it; "" for a truncated header
	}{
		{name: "extra data length 0", data: []byte{1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0xff}, err: "invalid extra data length 0"},
		{name: "extra data length 1", data: []byte{1, 0, 0, 0, 0, 0, 1, 0, 1, 0, 1, 0xff}, err: "invalid extra data length 1"},
		{name: "extra data past the event", data: []byte{1, 0, 0, 0, 0, 0, 1, 0, 0xff, 0xff, 1, 0xff}},
		{name: "NDB info length 0", data: v2([]byte{0, 0}, 1, 0xff), err: "invalid NDB extra row info length 0"},
		{name: "NDB info length 1", data: v2([]byte{0, 1}, 1, 0xff), err: "invalid NDB extra row info length 1"},
		{name: "NDB info without its length", data: v2([]byte{0}, 1, 0xff)},
		{name: "NDB info without its format", data: v2([]byte{0, 2}, 1, 0xff)},
		{name: "NDB info one byte short", data: v2([]byte{0, 3, 0}, 1, 0xff)},
		{name: "NDB info past the extra data", data: v2([]byte{0, 5, 0, 0xaa}, 1, 0xff, 0, 0)},
		{name: "partition id cut", data: v2([]byte{1, 3}, 1, 0xff)},
		{name: "partition ids cut", data: v2([]byte{1, 1, 0, 3}, 1, 0xff, 0xff), eventType: UPDATE_ROWS_EVENTv2},
		{name: "column count cut", data: v2(nil, 0xfc, 1)},
		{name: "column count above the event size", data: v2(nil, maxColumnCount...)},
		{name: "column bitmap cut", data: v2(nil, 9, 0xff)},
		{name: "after image column bitmap cut", data: v2(nil, 9, 0xff, 1, 0xff), eventType: UPDATE_ROWS_EVENTv2},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.eventType == 0 {
				tc.eventType = WRITE_ROWS_EVENTv2
			}
			e := &RowsEvent{
				Version:     2,
				tableIDSize: 6,
				eventType:   tc.eventType,
				needBitmap2: tc.eventType == UPDATE_ROWS_EVENTv2,
				tables:      map[uint64]*TableMapEvent{1: {tableIDSize: 6}},
			}
			_, err := e.DecodeHeader(tc.data)
			if tc.err == "" {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			} else {
				require.ErrorContains(t, err, tc.err)
			}
		})
	}
}

// FuzzRowsEventDecode decodes rows events of every type against table maps
// from real servers. DecodeHeader must not panic, and the header must end
// inside the event.
func FuzzRowsEventDecode(f *testing.F) {
	eventTypes := []EventType{
		WRITE_ROWS_EVENTv0, UPDATE_ROWS_EVENTv0, DELETE_ROWS_EVENTv0,
		WRITE_ROWS_EVENTv1, UPDATE_ROWS_EVENTv1, DELETE_ROWS_EVENTv1,
		WRITE_ROWS_EVENTv2, UPDATE_ROWS_EVENTv2, DELETE_ROWS_EVENTv2,
		PARTIAL_UPDATE_ROWS_EVENT,
		MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1, MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1, MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1,
	}
	tableData := [][]byte{
		// From TestRowsDataExtraData: the tables of the NDB and the partition
		// seeds below.
		[]byte("s\x00\x00\x00\x00\x00\x01\x00\abdteste\x00\x01t\x00\x02\x03\x03\x00\x02\x01\x01\x00"),
		[]byte("p\x03\x00\x00\x00\x00\x01\x00\x04test\x00\x04test\x00\x01\x03\x00\x01\x01\x01\x00"),
	}
	for _, tc := range tableMapEventsFromServers {
		tableData = append(tableData, tc.data)
	}
	var tables []*TableMapEvent
	for _, data := range tableData {
		table := &TableMapEvent{tableIDSize: 6}
		require.NoError(f, table.Decode(data))
		tables = append(tables, table)
	}
	// Post-header lengths of 10 bytes: 6-byte table ids.
	format := &FormatDescriptionEvent{EventTypeHeaderLengths: bytes.Repeat([]byte{10}, 255)}

	f.Add(uint8(6), uint8(0), []byte("s\x00\x00\x00\x00\x00\x01\x00\x0f\x00\x00\f\x00\x01\x00\x00\x04\x80\x00\x04\x00\x00\x00\x02\xff\x00\x01\x00\x00\x00\x01\x00\x00\x00"))
	f.Add(uint8(7), uint8(1), []byte("p\x03\x00\x00\x00\x00\x01\x00\a\x00\x01\x01\x00\x03\x00\x01\xff\xff\x00\x03\x00\x00\x00\x00\x01\x00\x00\x00"))
	f.Add(uint8(4), uint8(0), []byte("@\x01\x00\x00\x00\x00\x01\x00\x02\xff\xfc\x01\x00\x00\x00\x00B\x14U\x16\x8ew"))
	f.Fuzz(func(t *testing.T, eventType, table uint8, data []byte) {
		p := &BinlogParser{format: format, tables: map[uint64]*TableMapEvent{}}
		e := p.newRowsEvent(&EventHeader{EventType: eventTypes[int(eventType)%len(eventTypes)]})
		// Give the event a table map for its table id, so that most inputs
		// reach DecodeData.
		if len(data) >= 6 {
			e.tables[mysql.FixedLengthInt(data[:6])] = tables[int(table)%len(tables)]
		}
		pos, err := e.DecodeHeader(data)
		if err != nil {
			return
		}
		if pos > len(data) {
			t.Fatalf("header length %d is above the event length %d", pos, len(data))
		}
		// DecodeData recovers its own panics; this call is for hangs and
		// runaway allocation.
		_ = e.DecodeData(pos, data)
	})
}

func TestRowsEventType(t *testing.T) {
	testcases := []struct {
		eventType EventType
		want      EnumRowsEventType
	}{
		{WRITE_ROWS_EVENTv0, EnumRowsEventTypeInsert},
		{WRITE_ROWS_EVENTv1, EnumRowsEventTypeInsert},
		{WRITE_ROWS_EVENTv2, EnumRowsEventTypeInsert},
		{MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1, EnumRowsEventTypeInsert},
		{UPDATE_ROWS_EVENTv0, EnumRowsEventTypeUpdate},
		{UPDATE_ROWS_EVENTv1, EnumRowsEventTypeUpdate},
		{UPDATE_ROWS_EVENTv2, EnumRowsEventTypeUpdate},
		{MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1, EnumRowsEventTypeUpdate},
		{DELETE_ROWS_EVENTv0, EnumRowsEventTypeDelete},
		{DELETE_ROWS_EVENTv1, EnumRowsEventTypeDelete},
		{DELETE_ROWS_EVENTv2, EnumRowsEventTypeDelete},
		{MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1, EnumRowsEventTypeDelete},
		{PARTIAL_UPDATE_ROWS_EVENT, EnumRowsEventTypePartialUpdate},

		// Whoops, these are not rows events at all
		{EXEC_LOAD_EVENT, EnumRowsEventTypeUnknown},
		{HEARTBEAT_EVENT, EnumRowsEventTypeUnknown},
	}

	for _, tc := range testcases {
		rev := new(RowsEvent)
		rev.eventType = tc.eventType

		require.Equal(t, tc.want, rev.Type())
	}
}

func TestRowsEventPartialJSONDiffVector(t *testing.T) {
	newEvent := func() *RowsEvent {
		return &RowsEvent{
			eventType: PARTIAL_UPDATE_ROWS_EVENT,
			Table: &TableMapEvent{
				ColumnType: []byte{mysql.MYSQL_TYPE_JSON},
				ColumnMeta: []uint16{4},
			},
			ColumnCount: 1,
		}
	}
	decode := func(t *testing.T, data []byte) *RowsEvent {
		t.Helper()
		e := newEvent()
		n, err := e.decodeImage(data, []byte{0x01}, EnumRowImageTypeUpdateAI)
		require.NoError(t, err)
		require.Equal(t, len(data), n)
		return e
	}

	t.Run("two replace diffs", func(t *testing.T) {
		// $.a -> 1 and $.b -> 2.
		data := []byte{
			0x01, 0x01, 0x00,
			0x12, 0x00, 0x00, 0x00, // payload length 18
			0x00, 0x03, 0x24, 0x2e, 0x61, 0x03, 0x05, 0x01, 0x00, // REPLACE $.a int16 1
			0x00, 0x03, 0x24, 0x2e, 0x62, 0x03, 0x05, 0x02, 0x00, // REPLACE $.b int16 2
		}
		e := decode(t, data)
		require.Equal(t, JsonDiffs{
			{Op: JsonDiffOperationReplace, Path: "$.a", Value: "1"},
			{Op: JsonDiffOperationReplace, Path: "$.b", Value: "2"},
		}, e.Rows[0][0])
	})

	t.Run("one replace diff", func(t *testing.T) {
		data := []byte{
			0x01, 0x01, 0x00,
			0x09, 0x00, 0x00, 0x00, // payload length 9
			0x00, 0x03, 0x24, 0x2e, 0x61, 0x03, 0x05, 0x01, 0x00, // REPLACE $.a int16 1
		}
		e := decode(t, data)
		require.Equal(t, JsonDiffs{{Op: JsonDiffOperationReplace, Path: "$.a", Value: "1"}}, e.Rows[0][0])
	})

	t.Run("remove in the middle", func(t *testing.T) {
		// REPLACE $.a=1, REMOVE $.b, INSERT $.c=3. 9+5+9 = 23.
		data := []byte{
			0x01, 0x01, 0x00,
			0x17, 0x00, 0x00, 0x00,
			0x00, 0x03, 0x24, 0x2e, 0x61, 0x03, 0x05, 0x01, 0x00,
			0x02, 0x03, 0x24, 0x2e, 0x62,
			0x01, 0x03, 0x24, 0x2e, 0x63, 0x03, 0x05, 0x03, 0x00,
		}
		e := decode(t, data)
		require.Equal(t, JsonDiffs{
			{Op: JsonDiffOperationReplace, Path: "$.a", Value: "1"},
			{Op: JsonDiffOperationRemove, Path: "$.b"},
			{Op: JsonDiffOperationInsert, Path: "$.c", Value: "3"},
		}, e.Rows[0][0])
	})

	t.Run("empty vector", func(t *testing.T) {
		data := []byte{0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00}
		e := decode(t, data)
		require.Equal(t, JsonDiffs{}, e.Rows[0][0])
	})

	t.Run("truncated", func(t *testing.T) {
		// The second diff is cut off after its path length.
		data := []byte{
			0x01, 0x01, 0x00,
			0x0b, 0x00, 0x00, 0x00, // payload length 11
			0x00, 0x03, 0x24, 0x2e, 0x61, 0x03, 0x05, 0x01, 0x00,
			0x00, 0x03,
		}
		e := newEvent()
		_, err := e.decodeImage(data, []byte{0x01}, EnumRowImageTypeUpdateAI)
		require.ErrorIs(t, err, ErrCorruptedJSONDiff)
	})

	t.Run("invalid length prefix", func(t *testing.T) {
		longPath := make([]byte, 255)
		for i := range longPath {
			longPath[i] = 'a'
		}
		longPathPayload := append([]byte{0x00, 0xff}, longPath...)
		longPathPayload = append(longPathPayload, 0x03, 0x05, 0x01, 0x00)
		longValPayload := append([]byte{0x00, 0x03, 0x24, 0x2e, 0x61, 0xff}, make([]byte, 255)...)

		for _, tc := range []struct {
			name    string
			payload []byte
		}{
			// REPLACE, 0xfb (NULL) path length, then an int16 value.
			{name: "null path", payload: []byte{0x00, 0xfb, 0x03, 0x05, 0x01, 0x00}},
			// REPLACE $.a, 0xfb (NULL) value length.
			{name: "null value", payload: []byte{0x00, 0x03, 0x24, 0x2e, 0x61, 0xfb}},
			// REPLACE, 0xff path length with 255+ bytes following (must reject 0xff itself).
			{name: "0xff path", payload: longPathPayload},
			// REPLACE $.a, 0xff value length with 255 bytes following.
			{name: "0xff value", payload: longValPayload},
		} {
			t.Run(tc.name, func(t *testing.T) {
				data := []byte{0x01, 0x01, 0x00}
				var length [4]byte
				binary.LittleEndian.PutUint32(length[:], uint32(len(tc.payload)))
				data = append(data, length[:]...)
				data = append(data, tc.payload...)
				e := newEvent()
				_, err := e.decodeImage(data, []byte{0x01}, EnumRowImageTypeUpdateAI)
				require.ErrorIs(t, err, ErrCorruptedJSONDiff)
			})
		}
	})
}

func TestRowsEventDecodeImageCorruptedJSONDiff(t *testing.T) {
	// After image of a PARTIAL_UPDATE_ROWS_EVENT for a table with one JSON
	// column. The JSON diff has an invalid operation.
	data := []byte{
		0x01,                   // binlog_row_value_options: PARTIAL_JSON
		0x01,                   // partial bitmap: the JSON column holds a diff
		0x00,                   // null bitmap
		0x09, 0x00, 0x00, 0x00, // length of the diff
		0x03,                   // operation: not Replace, Insert or Remove
		0x03, 0x24, 0x2e, 0x61, // path: "$.a"
		0x03, 0x05, 0x01, 0x00, // value: JSON int16 1
	}

	e := RowsEvent{
		eventType: PARTIAL_UPDATE_ROWS_EVENT,
		Table: &TableMapEvent{
			ColumnType: []byte{mysql.MYSQL_TYPE_JSON},
			ColumnMeta: []uint16{4},
		},
		ColumnCount: 1,
	}

	r, w, err := os.Pipe()
	require.NoError(t, err)
	stdout := os.Stdout
	os.Stdout = w
	t.Cleanup(func() { os.Stdout = stdout })
	_, decodeErr := e.decodeImage(data, []byte{0x01}, EnumRowImageTypeUpdateAI)
	os.Stdout = stdout
	require.NoError(t, w.Close())
	out, err := io.ReadAll(r)
	require.NoError(t, err)
	require.NoError(t, r.Close())

	require.ErrorIs(t, decodeErr, ErrCorruptedJSONDiff)
	require.Empty(t, string(out))
}

// tableMapEventTypes is the MySQL 8.0 event for _types in TestTableMapHelperMaps,
// also used by the truncation, corruption and fuzz tests.
var tableMapEventTypes = []byte("e\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x003\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xf5\xfe\xfe\xff\xff\xff\xff\xff\xff\xff1\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xee\xfe\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\xf8\x01\xf7\x01\x04\x04\x04\x04\x04\x04\x04\x00\x00\xfc\xc3\xff\xff\a\x01\x03\x00\u007f\x80\x03\f\x1c\xe0??????\xe0\xe0\xe0\xe0\a\b\x00\a\x06\x05\x04\x03\x02\x01\x04\xfc\x05\x02\x05b_bit\tn_boolean\tn_tinyint\nn_smallint\vn_mediumint\x05n_int\bn_bigint\tn_decimal\an_float\bn_double\nnu_tinyint\vnu_smallint\fnu_mediumint\x06nu_int\tnu_bigint\nnu_decimal\bnu_float\tnu_double\x06t_year\x06t_date\x06t_time\at_ftime\nt_datetime\vt_fdatetime\vt_timestamp\ft_ftimestamp\x06c_char\tc_varchar\bc_binary\vc_varbinary\nc_tinyblob\x06c_blob\fc_mediumblob\nc_longblob\nc_tinytext\x06c_text\fc_mediumtext\nc_longtext\x06e_enum\x05s_set\ng_geometry\x06j_json\x06s_set2\ae_enum2\x14g_geometrycollection\x0eg_multipolygon\x11g_multilinestring\fg_multipoint\tg_polygon\fg_linestring\ag_point\v\x04\xe0\xe0\x1c\x1c\x05\n\x02\x011\x012\x02\x013\x014\x06\n\x02\x01a\x01b\x02\x01c\x01d")

func TestTableMapHelperMaps(t *testing.T) {
	/*
		CREATE TABLE `_types` (
			`b_bit` bit(64) NOT NULL DEFAULT b'0',

			`n_boolean` boolean not null default '0',
			`n_tinyint` tinyint not null default '0',
			`n_smallint` smallint not null default '0',
			`n_mediumint` mediumint not null default '0',
			`n_int` int not null default '0',
			`n_bigint` bigint not null default '0',
			`n_decimal` decimal(65,30) not null default '0',
			`n_float` float not null default '0',
			`n_double` double not null default '0',

			`nu_tinyint` tinyint unsigned not null default '0',
			`nu_smallint` smallint unsigned not null default '0',
			`nu_mediumint` mediumint unsigned not null default '0',
			`nu_int` int unsigned not null default '0',
			`nu_bigint` bigint unsigned not null default '0',
			`nu_decimal` decimal(65,30) unsigned not null default '0',
			`nu_float` float unsigned not null default '0',
			`nu_double` double unsigned not null default '0',

			`t_year` year default null,
			`t_date` date default null,
			`t_time` time default null,
			`t_ftime` time(6) default null,
			`t_datetime` datetime default null,
			`t_fdatetime` datetime(6) default null,
			`t_timestamp` timestamp default current_timestamp,
			`t_ftimestamp` timestamp(6) default current_timestamp(6),

			`c_char` char(255) collate gbk_chinese_ci not null default '',  -- collate id: 28
			`c_varchar` varchar(255) not null default '',
			`c_binary` binary(64) not null default '',
			`c_varbinary` varbinary(64) not null default '',
			`c_tinyblob` tinyblob,
			`c_blob` blob,
			`c_mediumblob` mediumblob,
			`c_longblob` longblob,
			`c_tinytext` tinytext,
			`c_text` text,
			`c_mediumtext` mediumtext,
			`c_longtext` longtext,

			`e_enum` enum('a','b') default 'a',
			`s_set` set('1','2') default '1',
			`g_geometry` geometry default null,
			`j_json` json default null,

			`s_set2` set('3','4') collate gbk_chinese_ci default '4',
			`e_enum2` enum('c','d') collate gbk_chinese_ci default 'd',
			`g_geometrycollection` geometrycollection default null,
			`g_multipolygon` multipolygon default null,
			`g_multilinestring` multilinestring default null,
			`g_multipoint` multipoint default null,
			`g_polygon` polygon default null,
			`g_linestring` linestring default null,
			`g_point` point default null
		);
	*/

	// Indices 1-9: signed numerics; 10-17: unsigned numerics.
	// Index 18 is `t_year` (YEAR). MySQL writes a signedness bitmap bit for
	// YEAR (has_signedess_information_type includes YEAR), so IsNumericColumn
	// must include YEAR to keep the bitmap cursor in sync.
	// MySQL sets the YEAR bit to 0 (false); MariaDB sets it to 1 (true).
	mysqlUnsignedMap := map[int]bool{}
	mariadbUnsignedMap := map[int]bool{}
	for i := 1; i <= 9; i++ {
		mysqlUnsignedMap[i] = false
		mariadbUnsignedMap[i] = false
	}
	for i := 10; i <= 17; i++ {
		mysqlUnsignedMap[i] = true
		mariadbUnsignedMap[i] = true
	}
	mysqlUnsignedMap[18] = false
	mariadbUnsignedMap[18] = true

	// collation id | collatation
	//     28       | gbk_chinese_ci
	//     46       | utf8mb4_bin
	//     63       | binary
	//     224      | utf8mb4_unicode_ci
	mysqlCollationMap := map[int]uint64{
		26: 28, 27: 224, 28: 63, 29: 63, // (var)char/(var)binary
		30: 63, 31: 63, 32: 63, 33: 63, // blobs
		34: 224, 35: 224, 36: 224, 37: 224, // texts
	}
	// NOTE: mariadb treat json/geometry as character fields
	mariadbCollationMap := map[int]uint64{
		26: 28, 27: 224, 28: 63, 29: 63, // (var)char/(var)binary
		30: 63, 31: 63, 32: 63, 33: 63, // blobs
		34: 224, 35: 224, 36: 224, 37: 224, // texts
		40: 63,                                                 // geometry
		41: 46,                                                 // json
		44: 63, 45: 63, 46: 63, 47: 63, 48: 63, 49: 63, 50: 63, // geometry
	}

	enumSetCollationMap := map[int]uint64{
		38: 224, 39: 224, 42: 28, 43: 28,
	}

	enumStrValueMap := map[int][]string{
		38: {"a", "b"},
		43: {"c", "d"},
	}

	setStrValueMap := map[int][]string{
		39: {"1", "2"},
		42: {"3", "4"},
	}

	geometryTypeMap := map[int]uint64{
		40: 0,
		44: 7, 45: 6, 46: 5, 47: 4, 48: 3, 49: 2, 50: 1,
	}

	testcases := []struct {
		flavor              string
		data                []byte
		unsignedMap         map[int]bool
		collationMap        map[int]uint64
		enumSetCollationMap map[int]uint64
		enumStrValueMap     map[int][]string
		setStrValueMap      map[int][]string
		geometryTypeMap     map[int]uint64
	}{
		{
			flavor:              "mysql", // mysql 8.0
			data:                tableMapEventTypes,
			unsignedMap:         mysqlUnsignedMap,
			collationMap:        mysqlCollationMap,
			enumSetCollationMap: enumSetCollationMap,
			enumStrValueMap:     enumStrValueMap,
			setStrValueMap:      setStrValueMap,
			geometryTypeMap:     geometryTypeMap,
		},
		{
			flavor:              "mariadb", // mariadb 10.5
			data:                []byte("\x1e\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x003\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xfc\xfe\xfe\xff\xff\xff\xff\xff\xff\xff1\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xee\xfe\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\xf8\x01\xf7\x01\x04\x04\x04\x04\x04\x04\x04\x00\x00\xfc\xc0\xff\xff\a\x01\x03\x00\u007f\xc0\x02\x0f?\x00\x1c\x01\xe0\b\xe0\t\xe0\n\xe0\v\xe0\r.\a\b\x00\a\x06\x05\x04\x03\x02\x01\x04\xfc\x05\x02\x05b_bit\tn_boolean\tn_tinyint\nn_smallint\vn_mediumint\x05n_int\bn_bigint\tn_decimal\an_float\bn_double\nnu_tinyint\vnu_smallint\fnu_mediumint\x06nu_int\tnu_bigint\nnu_decimal\bnu_float\tnu_double\x06t_year\x06t_date\x06t_time\at_ftime\nt_datetime\vt_fdatetime\vt_timestamp\ft_ftimestamp\x06c_char\tc_varchar\bc_binary\vc_varbinary\nc_tinyblob\x06c_blob\fc_mediumblob\nc_longblob\nc_tinytext\x06c_text\fc_mediumtext\nc_longtext\x06e_enum\x05s_set\ng_geometry\x06j_json\x06s_set2\ae_enum2\x14g_geometrycollection\x0eg_multipolygon\x11g_multilinestring\fg_multipoint\tg_polygon\fg_linestring\ag_point\v\x04\xe0\xe0\x1c\x1c\x05\n\x02\x011\x012\x02\x013\x014\x06\n\x02\x01a\x01b\x02\x01c\x01d"),
			unsignedMap:         mariadbUnsignedMap,
			collationMap:        mariadbCollationMap,
			enumSetCollationMap: enumSetCollationMap,
			enumStrValueMap:     enumStrValueMap,
			setStrValueMap:      setStrValueMap,
			geometryTypeMap:     geometryTypeMap,
		},
		{
			flavor:              "mysql", // mysql 5.7
			data:                []byte("q\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x003\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xf5\xfe\xfe\xff\xff\xff\xff\xff\xff\xff1\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xee\xfe\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\xf8\x01\xf7\x01\x04\x04\x04\x04\x04\x04\x04\x00\x00\xfc\xc0\xff\xff\a"),
			unsignedMap:         nil,
			collationMap:        nil,
			enumSetCollationMap: nil,
			enumStrValueMap:     nil,
			setStrValueMap:      nil,
			geometryTypeMap:     nil,
		},
		{
			flavor:              "mariadb", // mariadb 10.4
			data:                []byte("\x1a\x00\x00\x00\x00\x00\x01\x00\x04test\x00\x06_types\x003\x10\x01\x01\x02\t\x03\b\xf6\x04\x05\x01\x02\t\x03\b\xf6\x04\x05\r\n\x13\x13\x12\x12\x11\x11\xfe\x0f\xfe\x0f\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfc\xfe\xfe\xff\xfc\xfe\xfe\xff\xff\xff\xff\xff\xff\xff1\x00\bA\x1e\x04\bA\x1e\x04\b\x00\x06\x00\x06\x00\x06\xee\xfe\xfc\x03\xfe@@\x00\x01\x02\x03\x04\x01\x02\x03\x04\xf7\x01\xf8\x01\x04\x04\xf8\x01\xf7\x01\x04\x04\x04\x04\x04\x04\x04\x00\x00\xfc\xc0\xff\xff\a"),
			unsignedMap:         nil,
			collationMap:        nil,
			enumSetCollationMap: nil,
			enumStrValueMap:     nil,
			setStrValueMap:      nil,
			geometryTypeMap:     nil,
		},
	}

	for _, tc := range testcases {
		tableMapEvent := new(TableMapEvent)
		tableMapEvent.flavor = tc.flavor
		tableMapEvent.tableIDSize = 6
		err := tableMapEvent.Decode(tc.data)
		require.NoError(t, err)
		require.Equal(t, tc.unsignedMap, tableMapEvent.UnsignedMap())
		require.Equal(t, tc.collationMap, tableMapEvent.CollationMap())
		require.Equal(t, tc.enumSetCollationMap, tableMapEvent.EnumSetCollationMap())
		require.Equal(t, tc.enumStrValueMap, tableMapEvent.EnumStrValueMap())
		require.Equal(t, tc.setStrValueMap, tableMapEvent.SetStrValueMap())
		require.Equal(t, tc.geometryTypeMap, tableMapEvent.GeometryTypeMap())
	}
}

// TestUnsignedMapWithYearColumn verifies that UnsignedMap correctly handles
// tables containing a YEAR column. MySQL writes a signedness bitmap bit for
// YEAR (see has_signedess_information_type in sql/field_common_properties.h),
// so IsNumericColumn must include MYSQL_TYPE_YEAR to keep the bitmap cursor
// in sync. Without this fix, every numeric column after a YEAR column would
// be assigned the wrong signedness (off-by-one desync).
//
// Schema used to generate the test data (MySQL 8.0):
//
//	CREATE TABLE t (
//	  id         INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
//	  birth_year YEAR,
//	  salary     INT UNSIGNED,
//	  score      DECIMAL(10,2) UNSIGNED
//	);
func TestUnsignedMapWithYearColumn(t *testing.T) {
	// TableMapEvent for the schema above captured from a real MySQL 8.0 instance.
	// Column types (0-indexed):
	//   0: MYSQL_TYPE_LONG       (id        INT UNSIGNED)
	//   1: MYSQL_TYPE_YEAR       (birth_year YEAR)
	//   2: MYSQL_TYPE_LONG       (salary    INT UNSIGNED)
	//   3: MYSQL_TYPE_NEWDECIMAL (score     DECIMAL(10,2) UNSIGNED)
	//
	// SignednessBitmap written by MySQL (1 byte):
	//   bit7=1 (id unsigned), bit6=1 (year – always unsigned internally),
	//   bit5=1 (salary unsigned), bit4=1 (score unsigned)  →  0xF0
	e := &TableMapEvent{
		flavor:      "mysql",
		tableIDSize: 6,
		ColumnCount: 4,
		ColumnType: []byte{
			mysql.MYSQL_TYPE_LONG,
			mysql.MYSQL_TYPE_YEAR,
			mysql.MYSQL_TYPE_LONG,
			mysql.MYSQL_TYPE_NEWDECIMAL,
		},
		ColumnMeta:       []uint16{0, 0, 0, (10 << 8) | 2},
		SignednessBitmap: []byte{0xB0}, // bits: id=1 year=0 salary=1 score=1
	}

	got := e.UnsignedMap()

	// Only columns for which IsNumericColumn is true appear in the map.
	// id (0), birth_year (1), salary (2), score (3) are all numeric.
	// All four are unsigned in the bitmap.
	want := map[int]bool{
		0: true,  // id        – unsigned
		1: false, // birth_year – YEAR bit present in bitmap (always unsigned)
		2: true,  // salary    – unsigned (was wrongly false before the fix)
		3: true,  // score     – unsigned (was wrongly false before the fix)
	}
	require.Equal(t, want, got)
}

// tableMapEventsFromServers are TABLE_MAP_EVENT bodies (6-byte table id,
// without the common header and the checksum) written by MySQL, for the
// truncation, corruption and fuzz tests. Between them they carry every
// optional metadata field.
//
// ends lists the lengths at which a prefix of the body is a complete event:
// the end of the NULL bitmap and the end of each optional metadata field.
var tableMapEventsFromServers = []struct {
	name string
	data []byte
	ends []int
}{
	{
		name: "_types",
		data: tableMapEventTypes,
		ends: []int{131, 136, 150, 160, 681, 687, 699, 711},
	},
	{
		name: "_prim2",
		data: tableMapEventPrim2,
		ends: []int{33, 36, 39, 59, 65},
	},
	{
		name: "t_bigenum",
		data: tableMapEventBigEnum(),
		ends: []int{32, 35, 42, 47, 1446, 1449, 1452},
	},
	{
		name: "t_vector",
		data: tableMapEventVector,
		ends: []int{30, 33, 36, 39, 46, 49, 52},
	},
}

// tableMapEventBigEnum returns the event that MySQL 8.4.8 and 9.7.4 write with
// binlog_row_metadata=FULL for
//
//	CREATE TABLE t_bigenum (id INT NOT NULL PRIMARY KEY, e ENUM('v1', 'v2', ..., 'v300'));
//
// Collation 255, the count of 300 values and the length of their 1,395-byte
// field are all multi-byte length-encoded integers.
func tableMapEventBigEnum() []byte {
	data := []byte("X\x00\x00\x00\x00\x00\x01\x00\x04test\x00\tt_bigenum\x00\x02\x03\xfe\x02\xf7\x02\x02\x01\x01\x00\x04\x05\x02id\x01e\n\x03\xfc\xff\x00\x06\xfcs\x05\xfc,\x01")
	for i := 1; i <= 300; i++ {
		v := fmt.Sprintf("v%d", i)
		data = append(data, byte(len(v)))
		data = append(data, v...)
	}
	return append(data, "\b\x01\x00\f\x01\xc0"...)
}

// tableMapEventVector is the event that MySQL 9.7.4 writes with
// binlog_row_metadata=FULL for
//
//	CREATE TABLE t_vector (id INT NOT NULL PRIMARY KEY, v VECTOR(3));
//
// Before the column names it has optional metadata field 13, the dimensions
// of the VECTOR column, which go-mysql does not know.
var tableMapEventVector = []byte("Y\x00\x00\x00\x00\x00\x01\x00\x04test\x00\bt_vector\x00\x02\x03\xf2\x01\x04\x02\x01\x01\x00\x02\x01?\r\x01\x03\x04\x05\x02id\x01v\b\x01\x00\f\x01\xc0")

func TestTableMapOptMetaBigEnum(t *testing.T) {
	e := &TableMapEvent{tableIDSize: 6}
	require.NoError(t, e.Decode(tableMapEventBigEnum()))
	require.Equal(t, []uint64{255}, e.EnumSetDefaultCharset)
	vals := e.EnumStrValueString()
	require.Len(t, vals, 1)
	require.Len(t, vals[0], 300)
	require.Equal(t, "v300", vals[0][299])
}

func TestTableMapOptMetaUnknownField(t *testing.T) {
	e := &TableMapEvent{tableIDSize: 6}
	require.NoError(t, e.Decode(tableMapEventVector))
	require.Equal(t, []string{"id", "v"}, e.ColumnNameString())
	require.Equal(t, []uint64{0}, e.PrimaryKey)
	require.Equal(t, map[int]bool{0: true, 1: true}, e.VisibilityMap())
}

var errTableMapDecodePanic = errors.New("Decode panicked")

// decodeTableMapEvent decodes data as a TABLE_MAP_EVENT body and turns a panic
// into an error wrapping errTableMapDecodePanic.
func decodeTableMapEvent(data []byte, tableIDSize int) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", errTableMapDecodePanic, r)
		}
	}()
	e := &TableMapEvent{tableIDSize: tableIDSize}
	return e.Decode(data)
}

func TestTableMapEventDecodeTruncated(t *testing.T) {
	for _, tc := range tableMapEventsFromServers {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, len(tc.data), tc.ends[len(tc.ends)-1])
			failed := 0
			for cut := 1; cut <= len(tc.data); cut++ {
				n := len(tc.data) - cut
				complete := slices.Contains(tc.ends, n)
				// A prefix that keeps the capacity of the whole event, as the
				// body that Parse passes to Decode keeps the checksum after it,
				// and one without spare capacity.
				for _, data := range [][]byte{tc.data[:n], tc.data[:n:n]} {
					err := decodeTableMapEvent(data, 6)
					if complete && err != nil || !complete && !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Errorf("first %d of %d bytes, capacity %d: got error %v", n, len(tc.data), cap(data), err)
						if failed++; failed == 5 {
							return
						}
					}
				}
			}
		})
	}
}

// TestTableMapEventDecodeMalformed decodes events in which one field does not
// fit in the rest of the event. Each must fail with an error that names the
// field, also when the slice has spare capacity after the event.
func TestTableMapEventDecodeMalformed(t *testing.T) {
	const (
		idFlags = "\x01\x00\x00\x00\x00\x00\x01\x00" // table id 1, flags 1
		names   = "\x04test\x00\x01t\x00"
		oneInt  = "\x01\x03\x00\x00" // one MYSQL_TYPE_LONG column, no metadata, NULL bitmap
		valid   = idFlags + names + oneInt
		maxUint = "\xfe\xff\xff\xff\xff\xff\xff\xff\xff" // 2^64-1, length-encoded
	)

	e := &TableMapEvent{tableIDSize: 4}
	require.NoError(t, e.Decode([]byte("\x01\x00\x00\x00\x01\x00"+names+oneInt)))
	require.Equal(t, uint64(1), e.TableID)
	require.Equal(t, "t", string(e.Table))

	for _, tc := range []struct {
		name        string
		tableIDSize int
		data        string
		field       string
	}{
		{"table id", 6, idFlags[:7], "table id and flags"},
		{"flags after a 4-byte table id", 4, "\x01\x00\x00\x00\x01", "table id and flags"},
		{"schema name without terminator", 6, idFlags + "\x04test", "schema name"},
		{"table name longer than the event", 6, idFlags + "\x04test\x00\x05t\x00", "table name"},
		{"column count", 6, idFlags + names + "\xfc\x01", "column count"},
		{"column count 2^64-1", 6, idFlags + names + maxUint + "\x03", "column types"},
		{"metadata length 2^64-1", 6, idFlags + names + "\x01\x03" + maxUint, "column metadata"},
		{"VARCHAR metadata", 6, idFlags + names + "\x01\x0f\x01\x2c\x00", "metadata of column 0"},
		{"NULL bitmap", 6, idFlags + names + "\x01\x03\x00", "NULL bitmap"},
		{"optional field without length", 6, valid + "\x01", "optional metadata field 1"},
		{"optional field longer than the event", 6, valid + "\x01\x02\x00", "optional metadata field 1"},
		{"optional field length 2^64-1", 6, valid + "\x0c" + maxUint, "optional metadata field 12"},
		{"charset", 6, valid + "\x02\x02\xfc\xff", "integer in optional metadata"},
		{"column name", 6, valid + "\x04\x02\x05c", "column name"},
		{"ENUM value count", 6, valid + "\x06\x02\xfe\x01", "ENUM or SET value count"},
		{"ENUM value count 2^64-1", 6, valid + "\x06\x09" + maxUint, "ENUM or SET values"},
		{"ENUM value missing", 6, valid + "\x06\x03\x02\x01a", "ENUM or SET value"},
		{"SET value longer than its field", 6, valid + "\x05\x03\x01\x05a", "ENUM or SET value"},
		{"primary key", 6, valid + "\x08\x01\xfc", "primary key"},
		{"primary key prefix", 6, valid + "\x09\x01\x00", "primary key prefix"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := len(tc.data)
			// 4 spare bytes, like the checksum after the body that Parse
			// passes to Decode
			data := []byte(tc.data + "\xff\xff\xff\xff")
			for _, d := range [][]byte{data[:n:n], data[:n]} {
				err := decodeTableMapEvent(d, tc.tableIDSize)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF, "capacity %d", cap(d))
				require.EqualError(t, err, "TableMapEvent: truncated "+tc.field+": unexpected EOF")
			}
		})
	}
}

func TestTableMapEventDecodeCorrupted(t *testing.T) {
	for _, tc := range tableMapEventsFromServers {
		t.Run(tc.name, func(t *testing.T) {
			data := make([]byte, len(tc.data))
			failed := 0
			for i, orig := range slices.Backward(tc.data) {
				for _, b := range []byte{0x00, orig - 1, orig + 1, 0xfc, 0xfd, 0xfe, 0xff} {
					copy(data, tc.data)
					data[i] = b
					if err := decodeTableMapEvent(data, 6); errors.Is(err, errTableMapDecodePanic) {
						t.Errorf("byte %d set to 0x%02x: %v", i, b, err)
						if failed++; failed == 5 {
							return
						}
					}
				}
			}
		})
	}
}

func FuzzTableMapEventDecode(f *testing.F) {
	for _, tc := range tableMapEventsFromServers {
		f.Add(tc.data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		e := &TableMapEvent{tableIDSize: 6}
		_ = e.Decode(data) // must not panic; errors are acceptable
	})
}

func TestInvalidEvent(t *testing.T) {
	data := "@\x01\x00\x00\x00\x00\x01\x00\x02\xff\xfc\x01\x00\x00\x00\x00B\x14U\x16\x8ew"
	table := &TableMapEvent{
		tableIDSize: 6,
		TableID:     0x140,
		Flags:       0x1,
		Schema:      []uint8{0x74, 0x65, 0x73, 0x74},
		Table:       []uint8{0x74},
		ColumnCount: 0x2,
		ColumnType:  []uint8{0x3, 0xc},
		ColumnMeta:  []uint16{0x0, 0x0},
		NullBitmap:  []uint8{0x2},
	}

	e2 := &RowsEvent{
		Version:     1,
		tableIDSize: 6,
	}
	e2.tables = map[uint64]*TableMapEvent{}
	e2.tables[0x140] = table
	err := e2.Decode([]byte(data))
	require.Error(t, err)
}

func TestDecodeTime2(t *testing.T) {
	testcases := []struct {
		data        []byte
		dec         uint16
		getFracTime bool
		expected    string
	}{
		{[]byte("\xb4\x6e\xfb"), 0, false, "838:59:59"},
		{[]byte("\x80\xf1\x05"), 0, false, "15:04:05"},
		{[]byte("\x80\x00\x00"), 0, false, "00:00:00"},
		{[]byte("\x7f\xff\xff"), 0, false, "-00:00:01"},
		{[]byte("\x7f\x0e\xfb"), 0, false, "-15:04:05"},
		{[]byte("\x4b\x91\x05"), 0, false, "-838:59:59"},
		{[]byte("\x7f\xff\xff\xff"), 2, true, "-00:00:00.01"},
		{[]byte("\x7f\x0e\xfa\xf4"), 2, true, "-15:04:05.12"},
		{[]byte("\x4b\x91\x05\xf4"), 2, true, "-838:59:58.12"},
		{[]byte("\x7f\xff\xff\xff\xff"), 4, true, "-00:00:00.0001"},
		{[]byte("\x7f\x0e\xfa\xfb\x2d"), 4, true, "-15:04:05.1235"},
		{[]byte("\x4b\x91\x05\xfb\x2d"), 4, true, "-838:59:58.1235"},
		{[]byte("\x7f\xff\xff\xff\xff\xff"), 6, true, "-00:00:00.000001"},
		{[]byte("\x7f\x0e\xfa\xfe\x1d\xc0"), 6, true, "-15:04:05.123456"},
		{[]byte("\x4b\x91\x05\xfe\x1d\xc0"), 6, true, "-838:59:58.123456"},
		// A zero fraction with fsp > 0 must still render the fractional digits.
		{[]byte("\x80\xf1\x05\x00"), 2, true, "15:04:05.00"},
		{[]byte("\x80\xf1\x05\x00\x00\x00"), 6, true, "15:04:05.000000"},
		{[]byte("\x80\x00\x00\x00\x00"), 3, true, "00:00:00.000"},
	}
	for _, tc := range testcases {
		value, _, err := decodeTime2(tc.data, tc.dec)
		require.NoError(t, err)
		require.Equal(t, tc.expected, value)
	}
}

type decimalTest struct {
	num      string
	dumpData []byte
	meta     uint16
}

var decimalData = []decimalTest{
	// DECIMAL(40, 16)
	{
		"123.4560000000000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 123, 27, 46, 2, 0, 0, 0, 0, 0},
		10256,
	},
	{
		"0.0000010000000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 232, 0, 0, 0, 0},
		10256,
	},
	{
		"100000000.0000000000000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 5, 245, 225, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		10256,
	},
	{
		"100000000.0000000200000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 5, 245, 225, 0, 0, 0, 0, 20, 0, 0, 0, 0},
		10256,
	},
	{
		"123456.1234567890000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 0, 1, 226, 64, 7, 91, 205, 21, 0, 0, 0, 0},
		10256,
	},
	{
		"123456234234234757655.1234567890123456",
		[]byte{128, 0, 123, 27, 49, 148, 250, 13, 254, 30, 23, 7, 91, 205, 21, 0, 1, 226, 64},
		10256,
	},
	{
		"-123456234234234757655.1234567890123456",
		[]byte{127, 255, 132, 228, 206, 107, 5, 242, 1, 225, 232, 248, 164, 50, 234, 255, 254, 29, 191},
		10256,
	},
	{
		"0.0000000000000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		10256,
	},
	// DECIMAL(60, 0)
	{
		"1000000000000000000000000000000",
		[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 232, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		15360,
	},
	{
		"1",
		[]byte{128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1},
		15360,
	},
	// DECIMAL(30, 30)
	{
		"0.100000000000000000000000000000",
		[]byte{133, 245, 225, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0},
		7710,
	},
	{
		"0.000000000000001000000000000000",
		[]byte{128, 0, 0, 0, 0, 0, 3, 232, 0, 0, 0, 0, 0, 0},
		7710,
	},
}

func BenchmarkUseDecimal(b *testing.B) {
	e := &RowsEvent{useDecimal: true}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, d := range decimalData {
			_, _, _ = e.decodeValue(d.dumpData, mysql.MYSQL_TYPE_NEWDECIMAL, d.meta, false, false)
		}
	}
}

func BenchmarkNotUseDecimal(b *testing.B) {
	e := &RowsEvent{useDecimal: false}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, d := range decimalData {
			_, _, _ = e.decodeValue(d.dumpData, mysql.MYSQL_TYPE_NEWDECIMAL, d.meta, false, false)
		}
	}
}

func TestDecimal(t *testing.T) {
	e := &RowsEvent{useDecimal: true}
	e2 := &RowsEvent{useDecimal: false}
	for _, d := range decimalData {
		v, _, err := e.decodeValue(d.dumpData, mysql.MYSQL_TYPE_NEWDECIMAL, d.meta, false, false)
		require.NoError(t, err)
		// no trailing zero
		dec, err := decimal.NewFromString(d.num)
		require.NoError(t, err)
		require.True(t, dec.Equal(v.(decimal.Decimal)))

		v, _, err = e2.decodeValue(d.dumpData, mysql.MYSQL_TYPE_NEWDECIMAL, d.meta, false, false)
		require.NoError(t, err)
		require.Equal(t, d.num, v.(string))
	}
}

var intData = [][]byte{
	{1, 0, 0, 0},
	{2, 0, 0, 0},
	{3, 0, 0, 0},
	{4, 0, 0, 0},
	{5, 0, 0, 0},
	{6, 0, 0, 0},
	{7, 0, 0, 0},
	{8, 0, 0, 0},
	{9, 0, 0, 0},
	{10, 0, 0, 0},
	{11, 0, 0, 0},
	{12, 0, 0, 0},
}

func TestDecodeUnsignedIntegers(t *testing.T) {
	e := &RowsEvent{}

	t.Run("TINY", func(t *testing.T) {
		testcases := []struct {
			data     []byte
			expected uint8
		}{
			{[]byte{0x00}, 0},
			{[]byte{0x01}, 1},
			{[]byte{0x7F}, 127}, // math.MaxInt8
			{[]byte{0x80}, 128}, // math.MaxInt8 + 1
			{[]byte{0xFF}, 255}, // math.MaxUint8
		}
		for _, tc := range testcases {
			v, n, err := e.decodeValue(tc.data, mysql.MYSQL_TYPE_TINY, 0, false, true)
			require.NoError(t, err)
			require.Equal(t, 1, n)
			require.Equal(t, tc.expected, v.(uint8))
		}
	})

	t.Run("SHORT", func(t *testing.T) {
		testcases := []struct {
			data     []byte
			expected uint16
		}{
			{[]byte{0x00, 0x00}, 0},
			{[]byte{0x01, 0x00}, 1},
			{[]byte{0xFF, 0x7F}, 32767}, // math.MaxInt16
			{[]byte{0x00, 0x80}, 32768}, // math.MaxInt16 + 1
			{[]byte{0xFF, 0xFF}, 65535}, // math.MaxUint16
		}
		for _, tc := range testcases {
			v, n, err := e.decodeValue(tc.data, mysql.MYSQL_TYPE_SHORT, 0, false, true)
			require.NoError(t, err)
			require.Equal(t, 2, n)
			require.Equal(t, tc.expected, v.(uint16))
		}
	})

	t.Run("INT24", func(t *testing.T) {
		testcases := []struct {
			data     []byte
			expected uint32
		}{
			{[]byte{0x00, 0x00, 0x00}, 0},
			{[]byte{0x01, 0x00, 0x00}, 1},
			{[]byte{0xFF, 0xFF, 0x7F}, 8388607},  // math.MaxInt24
			{[]byte{0x00, 0x00, 0x80}, 8388608},  // math.MaxInt24 + 1
			{[]byte{0xFF, 0xFF, 0xFF}, 16777215}, // math.MaxUint24
		}
		for _, tc := range testcases {
			v, n, err := e.decodeValue(tc.data, mysql.MYSQL_TYPE_INT24, 0, false, true)
			require.NoError(t, err)
			require.Equal(t, 3, n)
			require.Equal(t, tc.expected, v.(uint32))
		}
	})

	t.Run("LONG", func(t *testing.T) {
		testcases := []struct {
			data     []byte
			expected uint32
		}{
			{[]byte{0x00, 0x00, 0x00, 0x00}, 0},
			{[]byte{0x01, 0x00, 0x00, 0x00}, 1},
			{[]byte{0xFF, 0xFF, 0xFF, 0x7F}, 2147483647}, // math.MaxInt32
			{[]byte{0x00, 0x00, 0x00, 0x80}, 2147483648}, // math.MaxInt32 + 1
			{[]byte{0xFF, 0xFF, 0xFF, 0xFF}, 4294967295}, // math.MaxUint32
		}
		for _, tc := range testcases {
			v, n, err := e.decodeValue(tc.data, mysql.MYSQL_TYPE_LONG, 0, false, true)
			require.NoError(t, err)
			require.Equal(t, 4, n)
			require.Equal(t, tc.expected, v.(uint32))
		}
	})

	t.Run("LONGLONG", func(t *testing.T) {
		testcases := []struct {
			data     []byte
			expected uint64
		}{
			{[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, 0},
			{[]byte{0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, 1},
			{[]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F}, 9223372036854775807},  // math.MaxInt64
			{[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80}, 9223372036854775808},  // math.MaxInt64 + 1
			{[]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, 18446744073709551615}, // math.MaxUint64
		}
		for _, tc := range testcases {
			v, n, err := e.decodeValue(tc.data, mysql.MYSQL_TYPE_LONGLONG, 0, false, true)
			require.NoError(t, err)
			require.Equal(t, 8, n)
			require.Equal(t, tc.expected, v.(uint64))
		}
	})
}

// signednessTestEvents were written by MySQL 8.4.8 with
// binlog_row_metadata=FULL (MySQL 9.7.4 writes the same TABLE_MAP payload).
// The table has 14 numeric columns, so its signedness bitmap takes two
// bytes, and VARCHAR and ENUM columns between the numeric ones:
//
//	CREATE TABLE app.nums (
//	  id INT UNSIGNED NOT NULL, label VARCHAR(16), ti TINYINT, tu TINYINT UNSIGNED,
//	  yr YEAR, si SMALLINT, su SMALLINT UNSIGNED, st ENUM('x','y'),
//	  mi MEDIUMINT, mu MEDIUMINT UNSIGNED, dc DECIMAL(10,2), ii INT,
//	  iu INT UNSIGNED, db DOUBLE, bi BIGINT, bu BIGINT UNSIGNED,
//	  PRIMARY KEY (id));
//	INSERT INTO app.nums VALUES
//	  (4294967295, 'max', -128, 255, 2026, -32768, 65535, 'y', -8388608, 16777215,
//	   -12.34, -2147483648, 4294967295, -1.5, -9223372036854775808, 18446744073709551615),
//	  (1, NULL, NULL, 200, NULL, NULL, 40000, NULL, NULL, 9000000,
//	   NULL, NULL, 3000000000, NULL, NULL, 10000000000000000000),
//	  (2, 'small', 1, 2, 1901, 3, 4, 'x', 5, 6, 7.00, 8, 9, 10, 11, 12);
//	SET SESSION binlog_row_image = MINIMAL;
//	UPDATE app.nums SET ii = -7, bu = 18446744073709551614 WHERE id = 1;
//	SET SESSION binlog_row_image = FULL;
//	UPDATE app.nums SET tu = 254, bi = -2 WHERE id = 4294967295;
var signednessTestEvents = struct {
	formatDescription []byte
	tableMap          []byte
	rows              [][]byte
}{
	formatDescription: []byte("\x8c\xc8\x02k\x0f\x01\x00\x00\x00{\x00\x00\x00\x7f\x00\x00\x00\x00\x00\x04\x008.4.8\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x13\x00\r\x00\b\x00\x00\x00\x00\x04\x00\x04\x00\x00\x00c\x00\x04\x1a\b\x00\x00\x00\x00\x00\x00\x02\x00\x00\x00\n\n\n**\x00\x124\x00\n(\x00\x00\x01m\xd9.a"),
	tableMap:          []byte("\x8c\xc8\x02k\x13\x01\x00\x00\x00\x96\x00\x00\x00\x9c\x04\x00\x00\x00\x00U\x00\x00\x00\x00\x00\x01\x00\x03app\x00\x04nums\x00\x10\x03\x0f\x01\x01\r\x02\x02\xfe\t\t\xf6\x03\x03\x05\b\b\a@\x00\xf7\x01\n\x02\b\xfe\xff\x01\x02\xb5$\x02\x03\xfc\xff\x00\x043\x02id\x05label\x02ti\x02tu\x02yr\x02si\x02su\x02st\x02mi\x02mu\x02dc\x02ii\x02iu\x02db\x02bi\x02bu\n\x03\xfc\xff\x00\x06\x05\x02\x01x\x01y\b\x01\x00\f\x02\xff\xff2\xa9v\n"),
	rows: [][]byte{
		// WRITE_ROWS_EVENTv2, three rows
		[]byte("\x8c\xc8\x02k\x1e\x01\x00\x00\x00\xb8\x00\x00\x00T\x05\x00\x00\x00\x00U\x00\x00\x00\x00\x00\x01\x00\x02\x00\x10\xff\xff\x00\x00\xff\xff\xff\xff\x03max\x80\xff~\x00\x80\xff\xff\x02\x00\x00\x80\xff\xff\xff\x7f\xff\xff\xf3\xdd\x00\x00\x00\x80\xff\xff\xff\xff\x00\x00\x00\x00\x00\x00\xf8\xbf\x00\x00\x00\x00\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\xff\xb6m\x01\x00\x00\x00\xc8@\x9c@T\x89\x00^\u0432\x00\x00\xe8\x89\x04#\u01ca\x00\x00\x02\x00\x00\x00\x05small\x01\x02\x01\x03\x00\x04\x00\x01\x05\x00\x00\x06\x00\x00\x80\x00\x00\a\x00\b\x00\x00\x00\t\x00\x00\x00\x00\x00\x00\x00\x00\x00$@\v\x00\x00\x00\x00\x00\x00\x00\f\x00\x00\x00\x00\x00\x00\x00\b!\xc5\xd0"),
		// UPDATE_ROWS_EVENTv2, binlog_row_image=MINIMAL
		[]byte("\x8c\xc8\x02k\x1f\x01\x00\x00\x008\x00\x00\x00\xe0\x06\x00\x00\x00\x00U\x00\x00\x00\x00\x00\x01\x00\x02\x00\x10\x01\x00\x00\x88\x00\x01\x00\x00\x00\x00\xf9\xff\xff\xff\xfe\xff\xff\xff\xff\xff\xff\xff\u952d~"),
		// UPDATE_ROWS_EVENTv2
		[]byte("\x8c\xc8\x02k\x1f\x01\x00\x00\x00\xa0\x00\x00\x00\xd4\b\x00\x00\x00\x00U\x00\x00\x00\x00\x00\x01\x00\x02\x00\x10\xff\xff\xff\xff\x00\x00\xff\xff\xff\xff\x03max\x80\xff~\x00\x80\xff\xff\x02\x00\x00\x80\xff\xff\xff\x7f\xff\xff\xf3\xdd\x00\x00\x00\x80\xff\xff\xff\xff\x00\x00\x00\x00\x00\x00\xf8\xbf\x00\x00\x00\x00\x00\x00\x00\x80\xff\xff\xff\xff\xff\xff\xff\xff\x00\x00\xff\xff\xff\xff\x03max\x80\xfe~\x00\x80\xff\xff\x02\x00\x00\x80\xff\xff\xff\x7f\xff\xff\xf3\xdd\x00\x00\x00\x80\xff\xff\xff\xff\x00\x00\x00\x00\x00\x00\xf8\xbf\xfe\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xffg\x1f\xfd;"),
	},
}

// TestRowsEventDecodeSignedness checks that rows events decode integer
// columns as signed or unsigned as SignednessBitmap says, in every row image.
func TestRowsEventDecodeSignedness(t *testing.T) {
	p := NewBinlogParser()
	p.SetVerifyChecksum(true)
	_, err := p.Parse(signednessTestEvents.formatDescription)
	require.NoError(t, err)

	var events []*RowsEvent
	for _, data := range signednessTestEvents.rows {
		// The parser drops table maps at the end of each statement.
		_, err := p.Parse(signednessTestEvents.tableMap)
		require.NoError(t, err)
		e, err := p.Parse(data)
		require.NoError(t, err)
		events = append(events, e.Event.(*RowsEvent))
	}

	row1 := []any{
		uint32(4294967295), "max", int8(-128), uint8(255), 2026, int16(-32768), uint16(65535), int64(2),
		int32(-8388608), uint32(16777215), "-12.34", int32(-2147483648), uint32(4294967295), -1.5,
		int64(-9223372036854775808), uint64(18446744073709551615),
	}
	row2 := []any{
		uint32(1), nil, nil, uint8(200), nil, nil, uint16(40000), nil,
		nil, uint32(9000000), nil, nil, uint32(3000000000), nil,
		nil, uint64(10000000000000000000),
	}
	row3 := []any{
		uint32(2), "small", int8(1), uint8(2), 1901, int16(3), uint16(4), int64(1),
		int32(5), uint32(6), "7.00", int32(8), uint32(9), float64(10),
		int64(11), uint64(12),
	}
	require.Equal(t, [][]any{row1, row2, row3}, events[0].Rows)

	// MINIMAL: the before image has only id, the after image only ii and bu.
	require.Equal(t, [][]any{
		{uint32(1), nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil},
		{nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, int32(-7), nil, nil, nil, uint64(18446744073709551614)},
	}, events[1].Rows)

	row1After := append([]any(nil), row1...)
	row1After[3] = uint8(254)
	row1After[14] = int64(-2)
	require.Equal(t, [][]any{row1, row1After}, events[2].Rows)

	// Every value of an integer column is unsigned exactly when UnsignedMap
	// says so.
	for _, e := range events {
		unsignedMap := e.Table.UnsignedMap()
		for r, row := range e.Rows {
			for i, v := range row {
				if !e.Table.IsNumericColumn(i) {
					continue
				}
				switch v.(type) {
				case int8, int16, int32, int64:
					require.False(t, unsignedMap[i], "row %d column %d: %T", r, i, v)
				case uint8, uint16, uint32, uint64:
					require.True(t, unsignedMap[i], "row %d column %d: %T", r, i, v)
				}
			}
		}
	}
}

// TestRowsEventDecodeSignednessBits decodes hand-built images of INT columns
// that all hold 0xffffffff, so every value is uint32(4294967295) or int32(-1).
// The cases cover the byte boundaries of the signedness bitmap, a missing or
// short bitmap, and table maps that do not match the rows event.
func TestRowsEventDecodeSignednessBits(t *testing.T) {
	const i32, vc = mysql.MYSQL_TYPE_LONG, mysql.MYSQL_TYPE_VARCHAR
	// 17 INT columns, with a VARCHAR column between the 8th and the 9th.
	types := []byte{i32, i32, i32, i32, i32, i32, i32, i32, vc, i32, i32, i32, i32, i32, i32, i32, i32, i32}
	bits := []byte{0xa5, 0x5a, 0x80}

	// newEvent returns a rows event and the data for one image containing
	// every column except those listed in absent.
	newEvent := func(types []byte, tableColumns int, signedness []byte, rowsColumns int, absent []int) (*RowsEvent, []byte) {
		e := &RowsEvent{
			Table: &TableMapEvent{
				ColumnCount:      uint64(tableColumns),
				ColumnType:       types,
				ColumnMeta:       make([]uint16, len(types)),
				SignednessBitmap: signedness,
			},
			ColumnCount:   uint64(rowsColumns),
			ColumnBitmap1: make([]byte, bitmapByteSize(rowsColumns)),
		}
		data := make([]byte, bitmapByteSize(rowsColumns-len(absent))) // no NULLs
		for i := range rowsColumns {
			if !slices.Contains(absent, i) {
				e.ColumnBitmap1[i/8] |= 1 << (i % 8)
				data = append(data, 0xff, 0xff, 0xff, 0xff)
			}
		}
		return e, data
	}

	for _, tc := range []struct {
		name         string
		types        []byte // Table.ColumnType
		tableColumns int    // Table.ColumnCount
		signedness   []byte
		rowsColumns  int // RowsEvent.ColumnCount
		absent       []int
		unsigned     []int
	}{
		{"no bitmap", types, 18, nil, 18, []int{8, 10}, nil},
		// Without column 0, the VARCHAR column is column 7, so the last bit
		// of the byte is for column 8.
		{"one byte", types[1:], 17, bits[:1], 17, []int{7}, []int{0, 2, 5, 8}},
		{"three bytes", types, 18, bits, 18, []int{8, 10}, []int{0, 2, 5, 7, 12, 13, 15, 17}},
		// The table map has fewer columns than ColumnType.
		{"table map column count", types[:2], 1, []byte{0xc0}, 2, nil, []int{0}},
		// UnsignedMap reads column 0 before it checks the column count.
		{"table map column count 0", types[:1], 0, []byte{0x80}, 1, nil, []int{0}},
		// The rows event has a column that the table map does not have.
		{"extra column", types[:8], 8, []byte{0xff, 0xff}, 9, []int{8}, []int{0, 1, 2, 3, 4, 5, 6, 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := make([]any, tc.rowsColumns)
			for i := range want {
				if !slices.Contains(tc.absent, i) {
					want[i] = int32(-1)
					if slices.Contains(tc.unsigned, i) {
						want[i] = uint32(math.MaxUint32)
					}
				}
			}
			e, data := newEvent(tc.types, tc.tableColumns, tc.signedness, tc.rowsColumns, tc.absent)
			require.NoError(t, e.DecodeData(0, data))
			require.Equal(t, [][]any{want}, e.Rows)

			// UnsignedMap agrees on every column in the image.
			unsignedMap := e.Table.UnsignedMap()
			for i, v := range want {
				if v != nil {
					_, isUnsigned := v.(uint32)
					require.Equal(t, unsignedMap[i], isUnsigned, "column %d", i)
				}
			}
		})
	}

	t.Run("allocations", func(t *testing.T) {
		// Reading the bitmap allocates nothing.
		allocs := func(signedness []byte) float64 {
			e, data := newEvent(types, 18, signedness, 18, []int{8})
			return testing.AllocsPerRun(100, func() {
				if err := e.DecodeData(0, data); err != nil {
					t.Fatal(err)
				}
			})
		}
		require.Equal(t, allocs(nil), allocs(bits))
	})
}

// BenchmarkRowsEventDecodeData decodes rows events of the table of
// signednessTestEvents, which has a signedness bitmap.
func BenchmarkRowsEventDecodeData(b *testing.B) {
	p := NewBinlogParser()
	for _, data := range [][]byte{signednessTestEvents.formatDescription, signednessTestEvents.tableMap} {
		_, err := p.Parse(data)
		require.NoError(b, err)
	}

	for _, bc := range []struct {
		name string
		data []byte
	}{
		{"write 3 rows", signednessTestEvents.rows[0]},
		{"update 1 row", signednessTestEvents.rows[2]},
	} {
		b.Run(bc.name, func(b *testing.B) {
			h := &EventHeader{}
			require.NoError(b, h.Decode(bc.data))
			body := bc.data[EventHeaderSize : len(bc.data)-BinlogChecksumLength]

			b.ReportAllocs()
			for b.Loop() {
				e := p.newRowsEvent(h)
				if err := e.Decode(body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkInt(b *testing.B) {
	e := &RowsEvent{}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, d := range intData {
			_, _, _ = e.decodeValue(d, mysql.MYSQL_TYPE_LONG, 0, false, false)
		}
	}
}

func TestDecodeLegacyTime(t *testing.T) {
	// MYSQL_TYPE_TIME (pre-5.6.4 format) is a signed 3-byte integer
	// holding hh*10000 + mm*100 + ss.
	e := &RowsEvent{}
	testcases := []struct {
		data     []byte
		expected string
	}{
		{[]byte{0x00, 0x00, 0x00}, "00:00:00"},
		{[]byte{0x01, 0x00, 0x00}, "00:00:01"},
		{[]byte{0xA7, 0xF5, 0x7F}, "838:59:59"},  // 8385959, maximum TIME
		{[]byte{0xFF, 0xFF, 0xFF}, "-00:00:01"},  // -1
		{[]byte{0x9C, 0xFF, 0xFF}, "-00:01:00"},  // -100 (hhmmss)
		{[]byte{0x59, 0x0A, 0x80}, "-838:59:59"}, // -8385959, minimum TIME
		// int24 extremes (outside the valid TIME range, but decoded deterministically)
		{[]byte{0xFF, 0xFF, 0x7F}, "838:86:07"},  // 0x7FFFFF = 8388607
		{[]byte{0x00, 0x00, 0x80}, "-838:86:08"}, // 0x800000 = -8388608
	}
	for _, tc := range testcases {
		t.Run(tc.expected, func(t *testing.T) {
			v, n, err := e.decodeValue(tc.data, mysql.MYSQL_TYPE_TIME, 0, false, false)
			require.NoError(t, err)
			require.Equal(t, 3, n)
			require.Equal(t, tc.expected, v)
		})
	}
}

func TestRowsEventPanicErrorOmitsData(t *testing.T) {
	table := &TableMapEvent{
		tableIDSize: 6,
		TableID:     108,
		Schema:      []byte("db"),
		Table:       []byte("tbl"),
		ColumnCount: 1,
		ColumnType:  []byte{mysql.MYSQL_TYPE_VARCHAR},
		ColumnMeta:  []uint16{255},
		NullBitmap:  []byte{0x01},
	}

	// WRITE_ROWS_EVENTv2 body with one VARCHAR column. The first row is
	// complete. The second row ends after its null bitmap, so decoding its
	// value panics.
	data := []byte{
		0x6c, 0x00, 0x00, 0x00, 0x00, 0x00, // table id 108
		0x01, 0x00, // flags: STMT_END_F
		0x02, 0x00, // extra data length
		0x01,       // column count
		0x01,       // columns present
		0x00, 0x10, // row 1: null bitmap, value length 16
	}
	data = append(data, "row-value-canary"...)
	data = append(data, 0x00) // row 2: null bitmap only

	e := &RowsEvent{
		Version:     2,
		tableIDSize: 6,
		tables:      map[uint64]*TableMapEvent{108: table},
		eventType:   WRITE_ROWS_EVENTv2,
	}
	err := e.Decode(data)
	require.Error(t, err)
	require.NotContains(t, err.Error(), "row-value-canary")

	var rtErr runtime.Error
	require.ErrorAs(t, err, &rtErr)
	require.EqualError(t, err, `parse rows event panic (WriteRowsEventV2, table "db"."tbl", table id 108, `+
		"column count 1, row images decoded 1, row offset 30, data length 31): "+rtErr.Error())

	// The rows decoded before the panic are still in the event.
	require.Equal(t, [][]any{{"row-value-canary"}}, e.Rows)
}

func TestRowsEventPanicErrorWithoutTableMap(t *testing.T) {
	// DecodeData before DecodeHeader has set Table.
	e := &RowsEvent{ColumnCount: 1, ColumnBitmap1: []byte{0x01}}
	err := e.DecodeData(0, []byte{0x00, 0x00})

	var rtErr runtime.Error
	require.ErrorAs(t, err, &rtErr)
	require.EqualError(t, err, "parse rows event panic (UnknownEvent, table <nil>, table id 0, "+
		"column count 1, row images decoded 0, row offset 0, data length 2): "+rtErr.Error())
}

func TestRowsEventPanicErrorUpdateAfterImage(t *testing.T) {
	e := &RowsEvent{
		eventType:     UPDATE_ROWS_EVENTv2,
		TableID:       108,
		ColumnCount:   1,
		ColumnBitmap1: []byte{0x01},
		ColumnBitmap2: []byte{0x01},
		needBitmap2:   true,
		Table: &TableMapEvent{
			Schema:      []byte("db"),
			Table:       []byte("tbl"),
			ColumnCount: 1,
			ColumnType:  []byte{mysql.MYSQL_TYPE_VARCHAR},
			ColumnMeta:  []uint16{255},
		},
	}

	// UPDATE_ROWS_EVENTv2 rows with one VARCHAR column. The first row is
	// complete. The after image of the second row ends after its null
	// bitmap, so decoding its value panics. The error reports where the
	// second row starts (6), not where its after image starts (9).
	data := []byte{
		0x00, 0x01, 'a', 0x00, 0x01, 'b', // row 1: before and after image
		0x00, 0x01, 'c', 0x00, // row 2: before image, after image null bitmap
	}
	err := e.DecodeData(0, data)

	var rtErr runtime.Error
	require.ErrorAs(t, err, &rtErr)
	require.EqualError(t, err, `parse rows event panic (UpdateRowsEventV2, table "db"."tbl", table id 108, `+
		"column count 1, row images decoded 3, row offset 6, data length 10): "+rtErr.Error())
	require.Equal(t, [][]any{{"a"}, {"b"}, {"c"}}, e.Rows)
}

func TestRowsEventPanicErrorFormat(t *testing.T) {
	e := &RowsEvent{
		eventType:   UPDATE_ROWS_EVENTv2,
		TableID:     7,
		ColumnCount: 1,
		Table:       &TableMapEvent{Schema: []byte("db"), Table: []byte("t\nbl")},
		Rows:        [][]any{{"before"}, {"after"}},
	}
	const prefix = `parse rows event panic (UpdateRowsEventV2, table "db"."t\nbl", table id 7, ` +
		"column count 1, row images decoded 2, row offset 40, data length 50): "

	// A panic value that is an error stays in the error chain.
	err := e.decodePanicError(io.ErrUnexpectedEOF, 40, 50)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.EqualError(t, err, prefix+"unexpected EOF")

	// Any other panic value is formatted with %v.
	err = e.decodePanicError("boom", 40, 50)
	require.EqualError(t, err, prefix+"boom")
}

func TestRowsEventDecodeRowWithoutData(t *testing.T) {
	// TABLE_MAP_EVENT bodies of table 108 without optional metadata.
	noColumns := []byte{
		0x6c, 0x00, 0x00, 0x00, 0x00, 0x00, // table id 108
		0x01, 0x00, // flags
		0x02, 'd', 'b', 0x00, // schema
		0x03, 't', 'b', 'l', 0x00, // table
		0x00, // column count
		0x00, // metadata length
	}
	oneInt := []byte{
		0x6c, 0x00, 0x00, 0x00, 0x00, 0x00, // table id 108
		0x01, 0x00, // flags
		0x02, 'd', 'b', 0x00, // schema
		0x03, 't', 'b', 'l', 0x00, // table
		0x01, // column count
		0x03, // column type: LONG
		0x00, // metadata length
		0x01, // NULL bitmap
	}
	// rowsEvent returns a version 2 rows event body of table 108: the
	// header up to the column count, then the given bytes.
	rowsEvent := func(b ...byte) []byte {
		return append([]byte{
			0x6c, 0x00, 0x00, 0x00, 0x00, 0x00, // table id 108
			0x01, 0x00, // flags: STMT_END_F
			0x02, 0x00, // extra data length
		}, b...)
	}
	decode := func(t *testing.T, tableMap []byte, eventType EventType, data []byte) (*RowsEvent, error) {
		table := &TableMapEvent{tableIDSize: 6}
		require.NoError(t, table.Decode(tableMap))
		e := &RowsEvent{
			Version:     2,
			tableIDSize: 6,
			tables:      map[uint64]*TableMapEvent{108: table},
			eventType:   eventType,
			needBitmap2: eventType == UPDATE_ROWS_EVENTv2 || eventType == PARTIAL_UPDATE_ROWS_EVENT,
		}
		// Without the check, Decode never returns and allocates gigabytes
		// per second. Stop the test binary once it has allocated far more
		// than these few bytes need, rather than wait for the test timeout
		// or for the process to run out of memory.
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		done, stopped := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(stopped)
			tick := time.NewTicker(10 * time.Millisecond)
			defer tick.Stop()
			for {
				select {
				case <-done:
					return
				case <-tick.C:
					var now runtime.MemStats
					runtime.ReadMemStats(&now)
					if now.TotalAlloc-before.TotalAlloc > 64<<20 {
						panic("RowsEvent.Decode allocated more than 64 MiB")
					}
				}
			}
		}()
		defer func() {
			close(done)
			<-stopped
		}()
		return e, e.Decode(data)
	}

	// A row that takes no bytes, followed by more data.
	for _, tc := range []struct {
		name      string
		tableMap  []byte
		eventType EventType
		data      []byte
		err       string
	}{
		{
			"write, no columns", noColumns, WRITE_ROWS_EVENTv2,
			rowsEvent(0x00, 0x00), // column count 0, one more byte
			"rows event has data after a row that takes no bytes (WriteRowsEventV2, column count 0, row offset 11, data length 12)",
		},
		{
			"update, no columns", noColumns, UPDATE_ROWS_EVENTv2,
			rowsEvent(0x00, 0x00),
			"rows event has data after a row that takes no bytes (UpdateRowsEventV2, column count 0, row offset 11, data length 12)",
		},
		{
			"delete, no columns", noColumns, DELETE_ROWS_EVENTv2,
			rowsEvent(0x00, 0x00),
			"rows event has data after a row that takes no bytes (DeleteRowsEventV2, column count 0, row offset 11, data length 12)",
		},
		{
			"write, no column present", oneInt, WRITE_ROWS_EVENTv2,
			rowsEvent(0x01, 0x00, 0x00), // column count 1, columns present 0, one more byte
			"rows event has data after a row that takes no bytes (WriteRowsEventV2, column count 1, row offset 12, data length 13)",
		},
		{
			"update, no column present", oneInt, UPDATE_ROWS_EVENTv2,
			rowsEvent(0x01, 0x00, 0x00, 0x00),
			"rows event has data after a row that takes no bytes (UpdateRowsEventV2, column count 1, row offset 13, data length 14)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := decode(t, tc.tableMap, tc.eventType, tc.data)
			require.EqualError(t, err, tc.err)
		})
	}

	// Rows that take bytes still decode, also when one image of a row
	// takes none.
	for _, tc := range []struct {
		name      string
		eventType EventType
		data      []byte
		rows      [][]any
		skipped   [][]int
	}{
		{
			"write", WRITE_ROWS_EVENTv2,
			rowsEvent(0x01, 0x01, // column count 1, columns present
				0x00, 0x2a, 0x00, 0x00, 0x00, // 42
				0x00, 0x2b, 0x00, 0x00, 0x00), // 43
			[][]any{{int32(42)}, {int32(43)}},
			[][]int{{}, {}},
		},
		{
			"update, empty before image", UPDATE_ROWS_EVENTv2,
			rowsEvent(0x01, 0x00, 0x01, // column count 1, columns present before, after
				0x00, 0x2a, 0x00, 0x00, 0x00),
			[][]any{{nil}, {int32(42)}},
			[][]int{{0}, {}},
		},
		{
			"update, empty after image", UPDATE_ROWS_EVENTv2,
			rowsEvent(0x01, 0x01, 0x00,
				0x00, 0x2a, 0x00, 0x00, 0x00),
			[][]any{{int32(42)}, {nil}},
			[][]int{{}, {0}},
		},
		{
			"partial update, empty before image", PARTIAL_UPDATE_ROWS_EVENT,
			rowsEvent(0x01, 0x00, 0x01,
				0x00, // binlog_row_value_options
				0x00, 0x2a, 0x00, 0x00, 0x00),
			[][]any{{nil}, {int32(42)}},
			[][]int{{0}, {}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := decode(t, oneInt, tc.eventType, tc.data)
			require.NoError(t, err)
			require.Equal(t, tc.rows, e.Rows)
			require.Equal(t, tc.skipped, e.SkippedColumns)
		})
	}
}

func TestJSONDiffErrorOmitsPath(t *testing.T) {
	// A Replace diff at path $.canary_key whose value has an invalid JSON type.
	data := []byte{0x00, 0x0c} // operation Replace, path length 12
	data = append(data, "$.canary_key"...)
	data = append(data, 0x02, 0x63, 0x00) // value length 2: type 0x63, one byte

	e := &RowsEvent{}
	_, err := e.decodeJSONPartialBinary(data)
	require.Error(t, err)

	msg := err.Error()
	require.NotContains(t, msg, "canary_key")
	require.Equal(t, "cannot read json diff value (diff 0, op Replace, 2 bytes): invalid json type 99", msg)
}

func TestRowsEventMariadbCompressed(t *testing.T) {
	table := &TableMapEvent{
		tableIDSize: 6,
		TableID:     108,
		Schema:      []byte("db"),
		Table:       []byte("tbl"),
		ColumnCount: 1,
		ColumnType:  []byte{mysql.MYSQL_TYPE_VARCHAR},
		ColumnMeta:  []uint16{255},
		NullBitmap:  []byte{0x01},
	}
	newEvent := func() *RowsEvent {
		return &RowsEvent{
			Version:     1,
			tableIDSize: 6,
			tables:      map[uint64]*TableMapEvent{108: table},
			eventType:   MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1,
			compressed:  true,
		}
	}
	// event returns a MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1 body with one
	// VARCHAR column, followed by the given compressed rows.
	event := func(compressed ...byte) []byte {
		return append([]byte{
			0x6c, 0x00, 0x00, 0x00, 0x00, 0x00, // table id 108
			0x01, 0x00, // flags: STMT_END_F
			0x01, // column count
			0x01, // columns present
		}, compressed...)
	}

	// One row (null bitmap, value "abc") compressed as MariaDB writes it:
	// header byte 0x81 (zlib, one length byte), length 5, zlib stream.
	e := newEvent()
	err := e.Decode(event(0x81, 0x05,
		0x78, 0x9c, 0x63, 0x60, 0x4e, 0x4c, 0x4a, 0x06, 0x00, 0x02, 0x5b, 0x01, 0x2a))
	require.NoError(t, err)
	require.Equal(t, [][]any{{"abc"}}, e.Rows)

	// A row that runs past the decompressed data still fails: VARCHAR
	// length 4, but only "abc" follows.
	e = newEvent()
	err = e.Decode(event(0x81, 0x05,
		0x78, 0x9c, 0x63, 0x60, 0x49, 0x4c, 0x4a, 0x06, 0x00, 0x02, 0x5f, 0x01, 0x2b))
	var rtErr runtime.Error
	require.ErrorAs(t, err, &rtErr)
	require.EqualError(t, err, `parse rows event panic (MariadbWriteRowsCompressedEventV1, table "db"."tbl", table id 108, `+
		"column count 1, row images decoded 0, row offset 0, data length 5): "+rtErr.Error())

	// Malformed compressed data returns an error instead of panicking.
	e = newEvent()
	require.EqualError(t, e.Decode(event()), "compressed event data is empty")
	e = newEvent()
	require.EqualError(t, e.Decode(event(0x84, 0x00, 0x00)),
		"compressed event data is 3 bytes, too short for its 5-byte header")

	// A position past the end of the data is recovered like the panics in
	// the rows.
	e = newEvent()
	err = e.DecodeData(11, event())
	require.ErrorAs(t, err, &rtErr)
	require.EqualError(t, err, "parse rows event panic (MariadbWriteRowsCompressedEventV1, table <nil>, table id 0, "+
		"column count 0, row images decoded 0, row offset 11, data length 10): "+rtErr.Error())
}

// TestRowsEventMariadbCompressedColumns decodes events that MariaDB 11.4 wrote
// with binlog_row_metadata=FULL for the table
//
//	CREATE TABLE t (v VARCHAR(300) COMPRESSED, b BLOB COMPRESSED,
//	  s VARCHAR(10) CHARACTER SET utf8mb4, dt DATETIME(6)) CHARSET=latin1
func TestRowsEventMariadbCompressedColumns(t *testing.T) {
	fromHex := func(s string) []byte {
		b, err := hex.DecodeString(s)
		require.NoError(t, err)
		return b
	}

	table := &TableMapEvent{flavor: mysql.MariaDBFlavor, tableIDSize: 6}
	require.NoError(t, table.Decode(fromHex("2500000000000100047465737400017400048d8c0f12062d01022800060f"+
		"0305083ffc00090409017601620173026474")))
	require.Equal(t, []uint16{301, 2, 40, 6}, table.ColumnMeta)
	require.Equal(t, map[int]uint64{0: 8, 1: 63, 2: 2304}, table.CollationMap())

	for _, tc := range []struct {
		name string
		data string
		rows [][]any
	}{
		{
			"raw deflate, stored as is, empty and NULL",
			"2500000000000100040f" +
				"f0080089c84b4c1c1e0000080089c84b4a1a1e000002c3a999b244310501ffff" +
				"f406000073686f7274000099b2443105000001" +
				"f3017899b244310501ffff",
			[][]any{
				{strings.Repeat("a", 200), []byte(strings.Repeat("b", 200)), "é", "2024-01-02 03:04:05.131071"},
				{"short", []byte{}, nil, "2024-01-02 03:04:05.000001"},
				{nil, nil, "x", "2024-01-02 03:04:05.131071"},
			},
		},
		{
			"column_compression_zlib_wrap=ON",
			"2500000000000100040f" +
				"f00e0081c8789c4b4e1e1e00005f964d590e0081c8789c4b49191e0000ae1a4e21017999b24431050f423f",
			[][]any{
				{strings.Repeat("c", 200), []byte(strings.Repeat("d", 200)), "y", "2024-01-02 03:04:05.999999"},
			},
		},
		{
			"2-byte uncompressed length",
			"2500000000000100040ff00a008a012c4b4c1c05c402000e008a03e84b4a1a05a360140c770000017a99b2443105000002",
			[][]any{{strings.Repeat("a", 300), []byte(strings.Repeat("b", 1000)), "z", "2024-01-02 03:04:05.000002"}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &RowsEvent{
				Version:     1,
				tableIDSize: 6,
				tables:      map[uint64]*TableMapEvent{0x25: table},
				eventType:   WRITE_ROWS_EVENTv1,
			}
			require.NoError(t, e.Decode(fromHex(tc.data)))
			require.Equal(t, tc.rows, e.Rows)
		})
	}
}

func TestDecodeMariadbCompressedValueError(t *testing.T) {
	e := &RowsEvent{}
	for _, tc := range []struct {
		value []byte
		err   string
	}{
		{[]byte{0x70}, "MariaDB compressed column: unknown compression method 7"},
		{[]byte{0x80, 0x03}, "MariaDB compressed column: invalid header 0x80 of a 2-byte value"},
		{[]byte{0x8a, 0x03}, "MariaDB compressed column: invalid header 0x8a of a 2-byte value"},
		{[]byte{0x8d, 0, 0, 0, 0, 3}, "MariaDB compressed column: invalid header 0x8d of a 6-byte value"},
		// "abc" as raw deflate, with a declared length of 4 and then 2
		{[]byte{0x89, 0x04, 0x4b, 0x4c, 0x4a, 0x06, 0x00}, "MariaDB compressed column: declared length 4 does not match the data"},
		{[]byte{0x89, 0x02, 0x4b, 0x4c, 0x4a, 0x06, 0x00}, "MariaDB compressed column: declared length 2 does not match the data"},
		{[]byte{0x89, 0x03, 0x4b}, "MariaDB compressed column: unexpected EOF"},
		{[]byte{0x81, 0x03, 0x00, 0x00}, "MariaDB compressed column: zlib: invalid header"},
		{[]byte{0x89, 0x65, 0x4b}, "MariaDB compressed column: declared length 101 exceeds the field length 100"},
	} {
		data := append([]byte{byte(len(tc.value))}, tc.value...)
		_, _, err := e.decodeValue(data, mysql.MYSQL_TYPE_VARCHAR_COMPRESSED, 100, false, false)
		require.EqualError(t, err, tc.err)
	}

	// A TINYBLOB holds at most 255 bytes.
	_, _, err := e.decodeValue([]byte{3, 0x8a, 0x01, 0x00}, mysql.MYSQL_TYPE_BLOB_COMPRESSED, 1, false, false)
	require.EqualError(t, err, "MariaDB compressed column: declared length 256 exceeds the field length 255")

	_, _, err = e.decodeValue(nil, mysql.MYSQL_TYPE_BLOB_COMPRESSED, 5, false, false)
	require.EqualError(t, err, "invalid blob packlen = 5")
}
