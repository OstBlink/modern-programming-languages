class Demo {
    int x = 0;

    public void run(int n) {
        int sum = 0;

        for (int i = 0; i < n; i++) {
            if (i == 3) {
                System.out.println("hit 3");
            } else {
                System.out.println(i);
            }
            sum = sum + i;
        }

        while (x < 2) {
            System.out.println("x=" + x);
            x = x + 1;
        }

        System.out.println(sum);
    }

    public static void main() {
        Demo d = new Demo();
        d.run(5);
    }
}
